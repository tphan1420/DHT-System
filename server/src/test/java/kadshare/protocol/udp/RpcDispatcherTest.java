package kadshare.protocol.udp;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

import kadshare.config.NodeConfig;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RpcDispatcherTest {
    @Test
    void fullRequestSlotsDropNewRequestsButStillDispatchResponsesAndRecover() throws Exception {
        try (Fixture f = new Fixture()) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch responseReceived = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            AtomicBoolean virtualHandler = new AtomicBoolean();
            KdpRequestHandler handler = (frame, address, port) -> {
                virtualHandler.set(Thread.currentThread().isVirtual());
                if (calls.incrementAndGet() == 1) {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("test handler was not released");
                        }
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                        return null;
                    }
                }
                return new KdpFrame(KdpMessageType.PONG, frame.rpcId(), f.localId, new byte[0]);
            };
            try (RpcDispatcher dispatcher = new RpcDispatcher(f.localId, f.transport, handler, 1)) {
                dispatcher.setResponseHandler((frame, address, port) -> responseReceived.countDown());
                try {
                    dispatcher.dispatch(f.frame(KdpMessageType.PING, 1), f.address, f.peer.getLocalPort());
                    assertTrue(entered.await(1, TimeUnit.SECONDS));
                    dispatcher.dispatch(f.frame(KdpMessageType.PING, 2), f.address, f.peer.getLocalPort());
                    dispatcher.dispatch(f.frame(KdpMessageType.PONG, 3), f.address, f.peer.getLocalPort());
                    assertTrue(responseReceived.await(1, TimeUnit.SECONDS));
                    assertEquals(1, calls.get());
                    assertTrue(virtualHandler.get());
                } finally {
                    release.countDown();
                }
                assertEquals(1, f.receive().rpcId());
                dispatcher.dispatch(f.frame(KdpMessageType.PING, 4), f.address, f.peer.getLocalPort());
                assertEquals(4, f.receive().rpcId());
                assertEquals(2, calls.get());
            }
        }
    }

    @Test
    void fullResponseSlotsDoNotBlockRequests() throws Exception {
        try (Fixture f = new Fixture()) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            try (RpcDispatcher dispatcher = new RpcDispatcher(f.localId, f.transport,
                    (frame, address, port) -> new KdpFrame(
                            KdpMessageType.PONG, frame.rpcId(), f.localId, new byte[0]), 1)) {
                dispatcher.setResponseHandler((frame, address, port) -> {
                    calls.incrementAndGet();
                    entered.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                });
                try {
                    dispatcher.dispatch(f.frame(KdpMessageType.PONG, 1), f.address, f.peer.getLocalPort());
                    assertTrue(entered.await(1, TimeUnit.SECONDS));
                    dispatcher.dispatch(f.frame(KdpMessageType.PONG, 2), f.address, f.peer.getLocalPort());
                    dispatcher.dispatch(f.frame(KdpMessageType.PING, 3), f.address, f.peer.getLocalPort());
                    assertEquals(3, f.receive().rpcId());
                    assertEquals(1, calls.get());
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test
    void handlerFailureReleasesSlotAndLaterRequestsStillWork() throws Exception {
        try (Fixture f = new Fixture()) {
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch recovered = new CountDownLatch(1);
            KdpRequestHandler handler = (frame, address, port) -> {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalArgumentException("simulated handler failure");
                }
                recovered.countDown();
                return null;
            };
            try (RpcDispatcher dispatcher = new RpcDispatcher(f.localId, f.transport, handler, 1)) {
                dispatcher.dispatch(f.frame(KdpMessageType.PING, 1), f.address, f.peer.getLocalPort());
                // Keep offering a later UDP request until the failed handler has released its slot.
                for (int attempt = 0; attempt < 20 && recovered.getCount() != 0; attempt++) {
                    dispatcher.dispatch(f.frame(KdpMessageType.PING, 2), f.address, f.peer.getLocalPort());
                    recovered.await(50, TimeUnit.MILLISECONDS);
                }
                assertTrue(recovered.await(1, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void closeInterruptsRunningTaskAndDropsLaterFrames() throws Exception {
        try (Fixture f = new Fixture()) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch interrupted = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            try (RpcDispatcher dispatcher = new RpcDispatcher(f.localId, f.transport, (frame, address, port) -> {
                calls.incrementAndGet();
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    interrupted.countDown();
                }
                return null;
            }, 1)) {
                dispatcher.dispatch(f.frame(KdpMessageType.PING, 1), f.address, f.peer.getLocalPort());
                assertTrue(entered.await(1, TimeUnit.SECONDS));
                dispatcher.close();
                assertTrue(interrupted.await(1, TimeUnit.SECONDS));
                dispatcher.dispatch(f.frame(KdpMessageType.PING, 2), f.address, f.peer.getLocalPort());
                assertEquals(1, calls.get());
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final NodeId localId = NodeId.random();
        private final NodeId peerId = NodeId.random();
        private final Inet4Address address;
        private final DatagramSocket peer;
        private final UdpTransport transport;

        private Fixture() throws Exception {
            address = (Inet4Address) InetAddress.getByName("127.0.0.1");
            int port;
            try (DatagramSocket reservation = new DatagramSocket(0)) {
                port = reservation.getLocalPort();
            }
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port,
                    4001, "127.0.0.1", 8080, "", 20, 1_000, 0, Path.of("target", "test-data"));
            transport = new UdpTransport(config, localId, new RoutingTable(localId, 20));
            peer = new DatagramSocket(new InetSocketAddress(address, 0));
            try {
                peer.setSoTimeout(1_000);
                transport.start();
            } catch (Exception exception) {
                close();
                throw exception;
            }
        }

        private KdpFrame frame(KdpMessageType type, long id) {
            return new KdpFrame(type, id, peerId, new byte[0]);
        }

        private KdpFrame receive() throws Exception {
            byte[] bytes = new byte[1201];
            DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
            peer.receive(packet);
            return KdpFrameCodec.decode(bytes, packet.getLength());
        }

        @Override
        public void close() {
            transport.close();
            peer.close();
        }
    }
}
