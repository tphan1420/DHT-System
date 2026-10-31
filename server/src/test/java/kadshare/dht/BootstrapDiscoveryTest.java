package kadshare.dht;

import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BootstrapDiscoveryTest {
    @Test
    void nodeBDiscoversNodeAUpdatesRoutingAndFindsNodesOverRealUdp() throws Exception {
        try (TestNode a = new TestNode();
             TestNode b = new TestNode();
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            assertTrue(a.routing.contactsSnapshot().isEmpty());
            assertTrue(b.routing.contactsSnapshot().isEmpty());
            var task = callers.submit(() -> {
                Contact bootstrap = b.rpc.discover(a.address, a.port);
                assertEquals(new Contact(a.id, a.address, a.port), bootstrap);
                // Discover returns a contact; routing is explicitly updated by the caller.
                assertTrue(b.routing.contactsSnapshot().isEmpty());
                b.routing.observe(bootstrap);
                return b.rpc.findNode(bootstrap, b.id);
            });
            // A only knows B, which is excluded from its own FIND_NODE response.
            assertEquals(List.of(), task.get(3, TimeUnit.SECONDS));
            assertEquals(List.of(new Contact(b.id, b.address, b.port)), a.routing.contactsSnapshot());
            assertEquals(List.of(new Contact(a.id, a.address, a.port)), b.routing.contactsSnapshot());
            assertEquals(0, a.rpc.pendingRpcCount());
            assertEquals(0, b.rpc.pendingRpcCount());
        }
    }

    private static final class TestNode implements AutoCloseable {
        private final NodeId id = NodeId.random();
        private final Inet4Address address;
        private final int port;
        private final RoutingTable routing = new RoutingTable(id, 20);
        private final UdpTransport transport;
        private final RpcClient rpc;

        private TestNode() throws Exception {
            address = (Inet4Address) InetAddress.getByName("127.0.0.1");
            try (DatagramSocket reservation = new DatagramSocket(0)) {
                port = reservation.getLocalPort();
            }
            // This test exercises RPC discovery, independently of future create/join orchestration.
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port,
                    4001, "127.0.0.1", 8080, "", 20, 1_000, 1, Path.of("target", "test-data"));
            transport = new UdpTransport(config, id, routing);
            rpc = new RpcClient(config, id, transport);
            transport.setResponseHandler(rpc);
            try {
                transport.start();
            } catch (Exception exception) {
                close();
                throw exception;
            }
        }

        @Override
        public void close() {
            rpc.close();
            transport.close();
        }
    }
}
