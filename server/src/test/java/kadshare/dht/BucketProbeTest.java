package kadshare.dht;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpStatus;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BucketProbeTest {
    @Test
    void pongKeepsOldPeerAndMovesItToMru() throws Exception {
        try (Fixture f = new Fixture(2)) {
            f.routing.observe(f.old);
            f.routing.observe(f.second);
            assertEquals(KBucket.Update.FULL, f.routing.observe(f.newcomer));
            KdpFrame ping = f.receive(f.oldSocket);
            f.reply(ping, KdpMessageType.PONG, new byte[0]);
            f.awaitIdle();
            assertEquals(List.of(f.second, f.old), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void exhaustedRetryReplacesOldPeerAndCleansPending() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            KdpFrame first = f.receive(f.oldSocket);
            KdpFrame retry = f.receive(f.oldSocket);
            assertEquals(first.rpcId(), retry.rpcId());
            f.awaitIdle();
            assertEquals(List.of(f.newcomer), f.routing.bucketSnapshot(2));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void singleEntryRefreshStillAllowsEvictionWhenOldNodeRemainsHead() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            f.receive(f.oldSocket);
            assertEquals(KBucket.Update.REFRESHED, f.routing.observe(f.old));
            f.awaitIdle();
            assertEquals(List.of(f.newcomer), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void otherPeerRefreshDoesNotCancelTimeoutReplacement() throws Exception {
        try (Fixture f = new Fixture(2)) {
            f.routing.observe(f.old);
            f.routing.observe(f.second);
            f.routing.observe(f.newcomer);
            f.receive(f.oldSocket);
            f.routing.observe(f.second);
            f.awaitIdle();
            assertEquals(List.of(f.second, f.newcomer), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void oldPeerMovingAwayFromHeadPreventsTimeoutReplacement() throws Exception {
        try (Fixture f = new Fixture(2)) {
            f.routing.observe(f.old);
            f.routing.observe(f.second);
            f.routing.observe(f.newcomer);
            f.receive(f.oldSocket);
            f.routing.observe(f.old);
            f.awaitIdle();
            assertEquals(List.of(f.second, f.old), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void otherPeerRefreshDoesNotCancelPongLruUpdate() throws Exception {
        try (Fixture f = new Fixture(2)) {
            f.routing.observe(f.old);
            f.routing.observe(f.second);
            f.routing.observe(f.newcomer);
            KdpFrame ping = f.receive(f.oldSocket);
            f.routing.observe(f.second);
            f.reply(ping, KdpMessageType.PONG, new byte[0]);
            f.awaitIdle();
            assertEquals(List.of(f.second, f.old), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void stalePongDoesNotOverwriteNewEndpoint() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            KdpFrame ping = f.receive(f.oldSocket);
            Contact changed = new Contact(f.old.nodeId(), f.address, f.newSocket.getLocalPort());
            f.routing.observe(changed);
            f.reply(ping, KdpMessageType.PONG, new byte[0]);
            f.awaitIdle();
            assertEquals(List.of(changed), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void incomingPeerGetsPongBeforeOldPeerProbeCompletes() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.send(f.newSocket, new KdpFrame(KdpMessageType.PING, 123, f.newcomer.nodeId(), new byte[0]));
            assertEquals(KdpMessageType.PONG, f.receive(f.newSocket).type());
            f.receive(f.oldSocket);
            assertEquals(List.of(f.old), f.routing.bucketSnapshot(2));
            f.awaitIdle();
            assertEquals(List.of(f.newcomer), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void burstStartsOnlyOneProbePerBucketAndLaterProbesStillWork() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            KdpFrame ping = f.receive(f.oldSocket);
            for (int index = 0; index < 100; index++) {
                f.routing.observe(f.second);
            }
            assertEquals(1, f.routing.activeProbeCount());
            assertEquals(1, f.rpc.pendingRpcCount());
            f.reply(ping, KdpMessageType.PONG, new byte[0]);
            f.awaitIdle();
            f.oldSocket.setSoTimeout(50);
            assertThrows(SocketTimeoutException.class, () -> f.receive(f.oldSocket));
            f.oldSocket.setSoTimeout(2000);
            f.routing.observe(f.second);
            f.receive(f.oldSocket);
            f.awaitIdle();
            assertEquals(List.of(f.second), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void remoteErrorDoesNotEvictPeer() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            KdpFrame ping = f.receive(f.oldSocket);
            f.reply(ping, KdpMessageType.ERROR, new byte[] {(byte) KdpStatus.BAD_REQUEST.wireValue()});
            f.awaitIdle();
            assertEquals(List.of(f.old), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void malformedPongDoesNotCountAsAlive() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            KdpFrame ping = f.receive(f.oldSocket);
            f.reply(ping, KdpMessageType.PONG, new byte[] {1});
            f.awaitIdle();
            assertEquals(List.of(f.newcomer), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void closeInterruptsProbeWithoutEvictionAndRejectsFurtherWork() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.routing.observe(f.newcomer);
            f.receive(f.oldSocket);
            assertTimeoutPreemptively(Duration.ofSeconds(2), f.routing::close);
            assertEquals(0, f.rpc.pendingRpcCount());
            assertEquals(0, f.routing.activeProbeCount());
            f.routing.observe(f.second);
            assertEquals(0, f.routing.activeProbeCount());
            assertEquals(List.of(f.old), f.routing.bucketSnapshot(2));
        }
    }

    @Test
    void localSendFailureDoesNotEvictPeer() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.routing.observe(f.old);
            f.transport.close();
            f.routing.observe(f.newcomer);
            f.awaitIdle();
            assertEquals(List.of(f.old), f.routing.bucketSnapshot(2));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    private static NodeId id(int value) {
        byte[] bytes = new byte[NodeId.LENGTH_BYTES];
        bytes[31] = (byte) value;
        return new NodeId(bytes);
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                fail("Condition did not complete before deadline");
            }
            Thread.sleep(5);
        }
    }

    private static final class Fixture implements AutoCloseable {
        final Inet4Address address = (Inet4Address) InetAddress.getByName("127.0.0.1");
        final DatagramSocket oldSocket = new DatagramSocket(0, address);
        final DatagramSocket newSocket = new DatagramSocket(0, address);
        final Contact old = new Contact(id(4), address, oldSocket.getLocalPort());
        final Contact second = new Contact(id(5), address, newSocket.getLocalPort());
        final Contact newcomer = new Contact(id(6), address, newSocket.getLocalPort());
        final RoutingTable routing;
        final UdpTransport transport;
        final RpcClient rpc;
        final int port;

        Fixture(int k) throws Exception {
            try (DatagramSocket reservation = new DatagramSocket(0, address)) {
                port = reservation.getLocalPort();
            }
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port,
                    4001, "127.0.0.1", 8080, "", k, 150, 1, Path.of("target", "test-data"));
            routing = new RoutingTable(id(0), k);
            transport = new UdpTransport(config, id(0), routing);
            rpc = new RpcClient(config, id(0), transport);
            transport.setResponseHandler(rpc);
            routing.enableProbing(rpc);
            try {
                oldSocket.setSoTimeout(2000);
                newSocket.setSoTimeout(2000);
                transport.start();
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        KdpFrame receive(DatagramSocket socket) throws Exception {
            byte[] bytes = new byte[1200];
            DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
            socket.receive(packet);
            return KdpFrameCodec.decode(bytes, packet.getLength());
        }

        void send(DatagramSocket socket, KdpFrame frame) throws Exception {
            byte[] bytes = KdpFrameCodec.encode(frame);
            socket.send(new DatagramPacket(bytes, bytes.length, address, port));
        }

        void reply(KdpFrame ping, KdpMessageType type, byte[] payload) throws Exception {
            send(oldSocket, new KdpFrame(type, ping.rpcId(), old.nodeId(), payload));
        }

        void awaitIdle() throws Exception {
            await(() -> routing.activeProbeCount() == 0);
        }

        @Override
        public void close() {
            routing.close();
            rpc.close();
            transport.close();
            oldSocket.close();
            newSocket.close();
        }
    }
}
