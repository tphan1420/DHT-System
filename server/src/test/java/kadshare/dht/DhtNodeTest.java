package kadshare.dht;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class DhtNodeTest {
    @Test
    void createBecomesJoinedWithoutBootstrapAndCannotStartTwice() throws Exception {
        try (Node node = new Node(NodeConfig.NodeMode.CREATE, "", 200)) {
            assertEquals(DhtNode.State.STARTING, node.dht.state());
            node.start();
            assertEquals(DhtNode.State.JOINED, node.dht.state());
            assertTrue(node.routing.contactsSnapshot().isEmpty());
            assertThrows(IllegalStateException.class, node.dht::start);
        }
    }

    @Test
    void joinDiscoversBootstrapAndCompletesSelfLookupOverRealUdp() throws Exception {
        try (Node seed = new Node(NodeConfig.NodeMode.CREATE, "", 300);
             Node joining = new Node(NodeConfig.NodeMode.JOIN, endpoint(seed.port), 300)) {
            seed.start();
            joining.start();
            await(() -> joining.dht.state() == DhtNode.State.JOINED);
            assertEquals(List.of(seed.id), joining.routing.contactsSnapshot().stream().map(Contact::nodeId).toList());
            assertEquals(List.of(joining.id), seed.routing.contactsSnapshot().stream().map(Contact::nodeId).toList());
            assertEquals(0, joining.rpc.pendingRpcCount());
        }
    }

    @Test
    void joinTriesNextBootstrapAfterTimeout() throws Exception {
        try (DatagramSocket silent = new DatagramSocket(0);
             Node seed = new Node(NodeConfig.NodeMode.CREATE, "", 200);
             Node joining = new Node(NodeConfig.NodeMode.JOIN,
                     endpoint(silent.getLocalPort()) + "," + endpoint(seed.port), 150)) {
            seed.start();
            joining.start();
            await(() -> joining.dht.state() == DhtNode.State.JOINED);
            assertTrue(joining.routing.contactsSnapshot().stream().anyMatch(c -> c.nodeId().equals(seed.id)));
            assertEquals(0, joining.rpc.pendingRpcCount());
        }
    }

    @Test
    void failedJoinStaysDisconnectedThenRetriesWhenBootstrapStarts() throws Exception {
        try (Node seed = new Node(NodeConfig.NodeMode.CREATE, "", 200);
             Node joining = new Node(NodeConfig.NodeMode.JOIN, endpoint(seed.port), 150)) {
            joining.start();
            await(() -> joining.dht.state() == DhtNode.State.DISCONNECTED);
            assertTrue(joining.routing.contactsSnapshot().isEmpty());
            seed.start();
            await(() -> joining.dht.state() == DhtNode.State.JOINED);
            assertEquals(0, joining.rpc.pendingRpcCount());
        }
    }

    @Test
    void pongAloneDoesNotMakeJoinSuccessful() throws Exception {
        try (DatagramSocket seed = new DatagramSocket(0);
             Node joining = new Node(NodeConfig.NodeMode.JOIN, endpoint(seed.getLocalPort()), 150);
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            seed.setSoTimeout(2_000);
            var script = workers.submit(() -> {
                byte[] bytes = new byte[1200];
                DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
                seed.receive(packet);
                KdpFrame ping = KdpFrameCodec.decode(bytes, packet.getLength());
                assertEquals(KdpMessageType.PING, ping.type());
                byte[] response = KdpFrameCodec.encode(new KdpFrame(
                        KdpMessageType.PONG, ping.rpcId(), NodeId.random(), new byte[0]));
                seed.send(new DatagramPacket(response, response.length, packet.getAddress(), packet.getPort()));
                packet.setLength(bytes.length);
                seed.receive(packet);
                assertEquals(KdpMessageType.FIND_NODE, KdpFrameCodec.decode(bytes, packet.getLength()).type());
                return null;
            });
            joining.start();
            script.get(3, TimeUnit.SECONDS);
            await(() -> joining.dht.state() == DhtNode.State.DISCONNECTED);
            assertEquals(0, joining.rpc.pendingRpcCount());
        }
    }

    @Test
    void closingJoinInterruptsLongRpcAndPreventsRestart() throws Exception {
        try (DatagramSocket silent = new DatagramSocket(0);
             Node joining = new Node(NodeConfig.NodeMode.JOIN, endpoint(silent.getLocalPort()), 60_000)) {
            joining.start();
            await(() -> joining.rpc.pendingRpcCount() == 1);
            long started = System.nanoTime();
            joining.dht.close();
            assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(1));
            assertEquals(DhtNode.State.STOPPING, joining.dht.state());
            assertEquals(0, joining.rpc.pendingRpcCount());
            assertThrows(IllegalStateException.class, joining.dht::start);
        }
    }

    @Test
    void closingDuringRetryBackoffDoesNotWaitForRetry() throws Exception {
        try (DatagramSocket silent = new DatagramSocket(0);
             Node joining = new Node(NodeConfig.NodeMode.JOIN, endpoint(silent.getLocalPort()), 100)) {
            joining.start();
            await(() -> joining.dht.state() == DhtNode.State.DISCONNECTED);
            long started = System.nanoTime();
            joining.dht.close();
            assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(1));
            assertEquals(DhtNode.State.STOPPING, joining.dht.state());
        }
    }

    @Test
    void malformedBootstrapIsRejectedBeforeStartingNetwork() throws Exception {
        for (String bootstrap : List.of("localhost", "localhost:0", "localhost:65536",
                "localhost:abc", ":4000", "localhost:4000,")) {
            assertThrows(IllegalArgumentException.class,
                    () -> new Node(NodeConfig.NodeMode.JOIN, bootstrap, 100));
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long started = System.nanoTime();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(5), "condition not reached");
            Thread.sleep(10);
        }
    }

    private static String endpoint(int port) {
        return "127.0.0.1:" + port;
    }

    private static final class Node implements AutoCloseable {
        final NodeId id = NodeId.random();
        final int port;
        final RoutingTable routing = new RoutingTable(id, 20);
        final UdpTransport transport;
        final RpcClient rpc;
        final DhtNode dht;

        Node(NodeConfig.NodeMode mode, String bootstrap, int timeoutMs) throws Exception {
            try (DatagramSocket reservation = new DatagramSocket(
                    new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0))) {
                port = reservation.getLocalPort();
            }
            NodeConfig config = new NodeConfig(mode, "127.0.0.1", port, 4001,
                    "127.0.0.1", 8080, bootstrap, 20, timeoutMs, 0, Path.of("target/test-data"));
            transport = new UdpTransport(config, id, routing);
            rpc = new RpcClient(config, id, transport);
            transport.setResponseHandler(rpc);
            dht = new DhtNode(config, id, routing, rpc, new LookupEngine(config, id, routing, rpc));
        }

        void start() throws Exception {
            transport.start();
            dht.start();
        }

        public void close() {
            dht.close();
            rpc.close();
            transport.close();
        }
    }
}
