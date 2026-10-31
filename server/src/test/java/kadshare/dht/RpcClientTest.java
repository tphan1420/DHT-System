package kadshare.dht;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.FindNodePayloadCodec;
import kadshare.protocol.udp.FindValuePayloadCodec;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpStatus;
import kadshare.protocol.udp.StorePayloadCodec;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RpcClientTest {
    @Test
    void discoverReturnsNodeIdFromPongWithoutKnowingItBeforehand() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Contact> result = f.workers.submit(() ->
                    f.client.discover(f.peer.address(), f.peer.udpPort()));
            KdpFrame request = f.receive();
            assertEquals(KdpMessageType.PING, request.type());
            assertEquals(0, request.payload().length);
            assertFalse(result.isDone());
            f.pong(request);
            assertEquals(f.peer, result.get(1, TimeUnit.SECONDS));
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void discoverRejectsWrongSourceIdTypeAndPayloadBeforeValidPong() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Contact> result = f.workers.submit(() ->
                    f.client.discover(f.peer.address(), f.peer.udpPort()));
            KdpFrame request = f.receive();
            KdpFrame pong = new KdpFrame(KdpMessageType.PONG, request.rpcId(), f.peer.nodeId(), new byte[0]);
            f.client.onResponse(pong, f.peer.address(), f.peer.udpPort() == 1 ? 2 : 1);
            f.client.onResponse(pong, (Inet4Address) InetAddress.getByName("127.0.0.2"), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.PONG, request.rpcId() + 1,
                    f.peer.nodeId(), new byte[0]), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.PONG, request.rpcId(),
                    request.senderId(), new byte[0]), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.STORE_RESP, request.rpcId(),
                    f.peer.nodeId(), StorePayloadCodec.encodeResponse(KdpStatus.OK, 60)),
                    f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.PONG, request.rpcId(),
                    f.peer.nodeId(), new byte[] {1}), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.ERROR, request.rpcId(),
                    f.peer.nodeId(), new byte[] {0}), f.peer.address(), f.peer.udpPort());
            assertEquals(1, f.client.pendingRpcCount());
            assertFalse(result.isDone());
            f.pong(request);
            assertEquals(f.peer, result.get(1, TimeUnit.SECONDS));
        }
    }

    @Test
    void discoverRetriesSamePingThenTimesOutAndDropsLatePong() throws Exception {
        try (Fixture f = new Fixture(100, 1)) {
            Future<Contact> result = f.workers.submit(() ->
                    f.client.discover(f.peer.address(), f.peer.udpPort()));
            KdpFrame first = f.receive();
            KdpFrame retry = f.receive();
            assertEquals(first.rpcId(), retry.rpcId());
            assertEquals(first.senderId(), retry.senderId());
            assertEquals(KdpMessageType.PING, retry.type());
            assertArrayEquals(first.payload(), retry.payload());
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
            f.client.onResponse(new KdpFrame(KdpMessageType.PONG, first.rpcId(),
                    f.peer.nodeId(), new byte[0]), f.peer.address(), f.peer.udpPort());
            assertEquals(0, f.client.pendingRpcCount());
            f.peerSocket.setSoTimeout(150);
            assertThrows(SocketTimeoutException.class, f::receive);
        }
    }

    @Test
    void interruptedDiscoverCleansPendingAndStopsRetries() throws Exception {
        try (Fixture f = new Fixture(150, 1)) {
            AtomicReference<Thread> caller = new AtomicReference<>();
            Future<Contact> result = f.workers.submit(() -> {
                caller.set(Thread.currentThread());
                return f.client.discover(f.peer.address(), f.peer.udpPort());
            });
            f.receive();
            caller.get().interrupt();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
            f.peerSocket.setSoTimeout(400);
            assertThrows(SocketTimeoutException.class, f::receive);
        }
    }

    @Test
    void closeWakesDiscoverAndRejectsNewDiscovery() throws Exception {
        try (Fixture f = new Fixture(60_000, 1)) {
            Future<Contact> result = f.workers.submit(() ->
                    f.client.discover(f.peer.address(), f.peer.udpPort()));
            f.receive();
            f.client.close();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
            assertThrows(IllegalStateException.class,
                    () -> f.client.discover(f.peer.address(), f.peer.udpPort()));
        }
    }

    @Test
    void discoverReportsValidRemoteErrorWithoutCreatingContact() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Contact> result = f.workers.submit(() ->
                    f.client.discover(f.peer.address(), f.peer.udpPort()));
            KdpFrame request = f.receive();
            f.send(new KdpFrame(KdpMessageType.ERROR, request.rpcId(), f.peer.nodeId(), new byte[] {1}));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(KdpRemoteException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void discoverValidatesEndpointAndAlreadyInterruptedCallerBeforeRegistering() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            assertThrows(NullPointerException.class, () -> f.client.discover(null, f.peer.udpPort()));
            for (int port : new int[] {-1, 0, 65_536}) {
                assertThrows(IllegalArgumentException.class, () -> f.client.discover(f.peer.address(), port));
            }
            Future<Void> result = f.workers.submit(() -> {
                Thread.currentThread().interrupt();
                assertThrows(InterruptedException.class,
                        () -> f.client.discover(f.peer.address(), f.peer.udpPort()));
                return null;
            });
            result.get(1, TimeUnit.SECONDS);
            assertEquals(0, f.client.pendingRpcCount());
            f.peerSocket.setSoTimeout(150);
            assertThrows(SocketTimeoutException.class, f::receive);
        }
    }

    @Test
    void pingBlocksCallingWorkerUntilMatchingPongArrives() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Void> result = f.workers.submit(() -> {
                assertTrue(Thread.currentThread().isVirtual());
                f.client.ping(f.peer);
                assertEquals(0, f.client.pendingRpcCount());
                return null;
            });
            KdpFrame request = f.receive();
            assertEquals(KdpMessageType.PING, request.type());
            assertFalse(result.isDone());
            f.pong(request);
            result.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void retriesSameRequestOnceThenTimesOutAndCleansPending() throws Exception {
        try (Fixture f = new Fixture(100, 1)) {
            Future<Void> result = f.ping();
            KdpFrame first = f.receive();
            KdpFrame retry = f.receive();
            assertEquals(first.rpcId(), retry.rpcId());
            assertEquals(first.type(), retry.type());
            assertArrayEquals(first.payload(), retry.payload());
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
            f.peerSocket.setSoTimeout(200);
            assertThrows(SocketTimeoutException.class, f::receive);
        }
    }

    @Test
    void threeCallerOwnedWorkersCanWaitConcurrentlyAndReceiveOutOfOrderResponses() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Void> first = f.ping();
            Future<Void> second = f.ping();
            Future<Void> third = f.ping();
            KdpFrame a = f.receive();
            KdpFrame b = f.receive();
            KdpFrame c = f.receive();
            assertEquals(3, f.client.pendingRpcCount());
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            assertFalse(third.isDone());
            f.pong(c);
            f.pong(b);
            f.pong(a);
            first.get(1, TimeUnit.SECONDS);
            second.get(1, TimeUnit.SECONDS);
            third.get(1, TimeUnit.SECONDS);
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void findNodeReturnsDecodedContactsDirectly() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            NodeId target = NodeId.random();
            Contact contact = new Contact(NodeId.random(), f.peer.address(), 4000);
            Future<List<Contact>> result = f.workers.submit(() -> f.client.findNode(f.peer, target));
            KdpFrame request = f.receive();
            assertEquals(target, FindNodePayloadCodec.decodeRequest(request.payload()));
            f.send(new KdpFrame(KdpMessageType.FIND_NODE_RESP, request.rpcId(), f.peer.nodeId(),
                    FindNodePayloadCodec.encodeResponse(List.of(contact))));
            assertEquals(List.of(contact), result.get(1, TimeUnit.SECONDS));
        }
    }

    @Test
    void findValueReturnsDecodedProvidersDirectly() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            ProviderEntry provider = new ProviderEntry(NodeId.random(), f.peer.address(), 4001);
            Future<FindValuePayloadCodec.FindValueResponse> result =
                    f.workers.submit(() -> f.client.findValue(f.peer, NodeId.random()));
            KdpFrame request = f.receive();
            f.send(new KdpFrame(KdpMessageType.FIND_VALUE_RESP, request.rpcId(), f.peer.nodeId(),
                    FindValuePayloadCodec.encodeProviders(List.of(provider))));
            assertEquals(List.of(provider), result.get(1, TimeUnit.SECONDS).providers());
        }
    }

    @Test
    void storeReturnsGrantedTtlDirectly() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            NodeId key = NodeId.random();
            Future<Long> result = f.workers.submit(() -> f.client.store(f.peer, key, 4001, 120));
            KdpFrame request = f.receive();
            assertEquals(new StorePayloadCodec.StoreRequest(key, 4001, 120),
                    StorePayloadCodec.decodeRequest(request.payload()));
            f.send(new KdpFrame(KdpMessageType.STORE_RESP, request.rpcId(), f.peer.nodeId(),
                    StorePayloadCodec.encodeResponse(KdpStatus.OK, 60)));
            assertEquals(60, result.get(1, TimeUnit.SECONDS));
        }
    }

    @Test
    void waitingRpcAndSlowCallerDoNotBlockOtherRpc() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            CountDownLatch returned = new CountDownLatch(1);
            CountDownLatch releaseCaller = new CountDownLatch(1);
            Future<Void> first = f.workers.submit(() -> {
                f.client.ping(f.peer);
                assertEquals(0, f.client.pendingRpcCount());
                returned.countDown();
                assertTrue(releaseCaller.await(5, TimeUnit.SECONDS));
                return null;
            });
            try {
                f.pong(f.receive());
                assertTrue(returned.await(1, TimeUnit.SECONDS));
                Future<Void> second = f.ping();
                f.pong(f.receive());
                second.get(1, TimeUnit.SECONDS);
            } finally {
                releaseCaller.countDown();
            }
            first.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void interruptCleansPendingStopsRetryAndIgnoresLateResponse() throws Exception {
        try (Fixture f = new Fixture(150, 1)) {
            CountDownLatch finished = new CountDownLatch(1);
            Future<Void> result = f.workers.submit(() -> {
                try {
                    f.client.ping(f.peer);
                    fail("RPC should be interrupted");
                } catch (InterruptedException expected) {
                    assertEquals(0, f.client.pendingRpcCount());
                } finally {
                    finished.countDown();
                }
                return null;
            });
            KdpFrame request = f.receive();
            assertTrue(result.cancel(true));
            assertTrue(finished.await(1, TimeUnit.SECONDS));
            assertEquals(0, f.client.pendingRpcCount());
            f.pong(request);
            f.peerSocket.setSoTimeout(400);
            assertThrows(SocketTimeoutException.class, f::receive);
            Future<Void> next = f.ping();
            f.pong(f.receive());
            next.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void alreadyInterruptedCallerDoesNotSendOrRegisterRpc() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Void> result = f.workers.submit(() -> {
                Thread.currentThread().interrupt();
                assertThrows(InterruptedException.class, () -> f.client.ping(f.peer));
                return null;
            });
            result.get(1, TimeUnit.SECONDS);
            assertEquals(0, f.client.pendingRpcCount());
            f.peerSocket.setSoTimeout(150);
            assertThrows(SocketTimeoutException.class, f::receive);
        }
    }

    @Test
    void closeWakesCallsWithIoExceptionAndRejectsNewCalls() throws Exception {
        try (Fixture f = new Fixture(60_000, 1)) {
            Future<Void> first = f.ping();
            f.receive();
            Future<Void> second = f.ping();
            f.receive();
            f.client.close();
            for (Future<Void> result : List.of(first, second)) {
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> result.get(1, TimeUnit.SECONDS));
                assertInstanceOf(IOException.class, failure.getCause());
            }
            assertEquals(0, f.client.pendingRpcCount());
            assertThrows(IllegalStateException.class, () -> f.client.ping(f.peer));
            f.client.close();
        }
    }

    @Test
    void malformedAndMismatchedResponsesLeavePendingUntilValidResponse() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<List<Contact>> result =
                    f.workers.submit(() -> f.client.findNode(f.peer, NodeId.random()));
            KdpFrame request = f.receive();
            byte[] valid = FindNodePayloadCodec.encodeResponse(List.of());
            f.client.onResponse(new KdpFrame(KdpMessageType.FIND_NODE_RESP,
                    request.rpcId() + 1, f.peer.nodeId(), valid), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.FIND_NODE_RESP,
                    request.rpcId(), NodeId.random(), valid), f.peer.address(), f.peer.udpPort());
            KdpFrame response = new KdpFrame(KdpMessageType.FIND_NODE_RESP,
                    request.rpcId(), f.peer.nodeId(), valid);
            f.client.onResponse(response, f.peer.address(), f.peer.udpPort() == 1 ? 2 : 1);
            f.client.onResponse(response, (Inet4Address) InetAddress.getByName("127.0.0.2"), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.PONG,
                    request.rpcId(), f.peer.nodeId(), new byte[0]), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.FIND_NODE_RESP,
                    request.rpcId(), f.peer.nodeId(), new byte[] {0, 1}), f.peer.address(), f.peer.udpPort());
            f.client.onResponse(new KdpFrame(KdpMessageType.ERROR,
                    request.rpcId(), f.peer.nodeId(), new byte[] {0}), f.peer.address(), f.peer.udpPort());
            assertEquals(1, f.client.pendingRpcCount());
            assertFalse(result.isDone());
            f.send(response);
            assertEquals(List.of(), result.get(1, TimeUnit.SECONDS));
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void malformedPayloadDoesNotConsumePendingForAnyResponseType() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            for (KdpMessageType type : List.of(KdpMessageType.PONG, KdpMessageType.FIND_NODE_RESP,
                    KdpMessageType.FIND_VALUE_RESP, KdpMessageType.STORE_RESP)) {
                Future<?> result = f.workers.submit(() -> {
                    return switch (type) {
                        case PONG -> { f.client.ping(f.peer); yield null; }
                        case FIND_NODE_RESP -> f.client.findNode(f.peer, NodeId.random());
                        case FIND_VALUE_RESP -> f.client.findValue(f.peer, NodeId.random());
                        case STORE_RESP -> f.client.store(f.peer, NodeId.random(), 4001, 60);
                        default -> throw new AssertionError(type);
                    };
                });
                KdpFrame request = f.receive();
                f.client.onResponse(new KdpFrame(type, request.rpcId(), f.peer.nodeId(),
                        type == KdpMessageType.PONG ? new byte[] {1} : new byte[] {0}),
                        f.peer.address(), f.peer.udpPort());
                assertFalse(result.isDone());
                assertEquals(1, f.client.pendingRpcCount());
                byte[] valid = switch (type) {
                    case PONG -> new byte[0];
                    case FIND_NODE_RESP -> FindNodePayloadCodec.encodeResponse(List.of());
                    case FIND_VALUE_RESP -> FindValuePayloadCodec.encodeContacts(List.of());
                    case STORE_RESP -> StorePayloadCodec.encodeResponse(KdpStatus.OK, 60);
                    default -> throw new AssertionError(type);
                };
                f.send(new KdpFrame(type, request.rpcId(), f.peer.nodeId(), valid));
                result.get(1, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void remoteErrorAndStoreFailureThrowAndCleanPending() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            Future<Void> ping = f.ping();
            KdpFrame request = f.receive();
            f.send(new KdpFrame(KdpMessageType.ERROR, request.rpcId(),
                    f.peer.nodeId(), new byte[] {1}));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> ping.get(1, TimeUnit.SECONDS));
            assertInstanceOf(KdpRemoteException.class, failure.getCause());
            Future<Long> store = f.workers.submit(() -> f.client.store(f.peer, NodeId.random(), 4001, 60));
            request = f.receive();
            f.send(new KdpFrame(KdpMessageType.STORE_RESP, request.rpcId(), f.peer.nodeId(),
                    StorePayloadCodec.encodeResponse(KdpStatus.STORAGE_FULL, 0)));
            failure = assertThrows(ExecutionException.class, () -> store.get(1, TimeUnit.SECONDS));
            assertInstanceOf(KdpRemoteException.class, failure.getCause());
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void sendFailureCleansPending() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            f.transport.close();
            assertThrows(IllegalStateException.class, () -> f.client.ping(f.peer));
            assertEquals(0, f.client.pendingRpcCount());
        }
    }

    @Test
    void responseInterruptRaceLeavesNoPendingEntries() throws Exception {
        try (Fixture f = new Fixture(1_000, 0)) {
            for (int iteration = 0; iteration < 30; iteration++) {
                CountDownLatch finished = new CountDownLatch(1);
                Future<Void> call = f.workers.submit(() -> {
                    try {
                        f.client.ping(f.peer);
                    } catch (InterruptedException expected) {
                        // Either interruption or a valid response may win this race.
                    } finally {
                        finished.countDown();
                    }
                    return null;
                });
                KdpFrame request = f.receive();
                CountDownLatch start = new CountDownLatch(1);
                Future<?> response = f.workers.submit(() -> {
                    start.await();
                    f.client.onResponse(new KdpFrame(KdpMessageType.PONG,
                            request.rpcId(), f.peer.nodeId(), new byte[0]),
                            f.peer.address(), f.peer.udpPort());
                    return null;
                });
                Future<?> cancel = f.workers.submit(() -> {
                    start.await();
                    call.cancel(true);
                    return null;
                });
                start.countDown();
                response.get(1, TimeUnit.SECONDS);
                cancel.get(1, TimeUnit.SECONDS);
                assertTrue(finished.await(1, TimeUnit.SECONDS));
                try {
                    call.get(1, TimeUnit.SECONDS);
                } catch (CancellationException expected) {
                    // Future.cancel marks the task cancelled even if the response arrived first.
                }
                assertEquals(0, f.client.pendingRpcCount());
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final int localPort;
        private final DatagramSocket peerSocket;
        private final Contact peer;
        private final UdpTransport transport;
        private final RpcClient client;
        private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();

        private Fixture(int timeoutMs, int retries) throws Exception {
            try (DatagramSocket reservation = new DatagramSocket(0)) {
                localPort = reservation.getLocalPort();
            }
            NodeId localId = NodeId.random();
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE,
                    "127.0.0.1", localPort, 4001, "127.0.0.1", 8080, "", 20,
                    timeoutMs, retries, Path.of("target", "test-data"));
            transport = new UdpTransport(config, localId, new RoutingTable(localId, config.dhtK()));
            client = new RpcClient(config, localId, transport);
            peerSocket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
            try {
                peerSocket.setSoTimeout(1_000);
                peer = new Contact(NodeId.random(),
                        (Inet4Address) InetAddress.getByName("127.0.0.1"), peerSocket.getLocalPort());
                transport.setResponseHandler(client);
                transport.start();
            } catch (Exception exception) {
                close();
                throw exception;
            }
        }

        private Future<Void> ping() {
            return workers.submit(() -> { client.ping(peer); return null; });
        }

        private KdpFrame receive() throws Exception {
            byte[] data = new byte[1201];
            DatagramPacket packet = new DatagramPacket(data, data.length);
            peerSocket.receive(packet);
            return KdpFrameCodec.decode(data, packet.getLength());
        }

        private void pong(KdpFrame request) throws Exception {
            send(new KdpFrame(KdpMessageType.PONG, request.rpcId(), peer.nodeId(), new byte[0]));
        }

        private void send(KdpFrame frame) throws Exception {
            byte[] bytes = KdpFrameCodec.encode(frame);
            peerSocket.send(new DatagramPacket(bytes, bytes.length, peer.address(), localPort));
        }

        @Override
        public void close() {
            client.close();
            transport.close();
            peerSocket.close();
            workers.shutdownNow();
            workers.close();
        }
    }
}
