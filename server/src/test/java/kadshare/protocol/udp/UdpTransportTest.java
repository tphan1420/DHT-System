package kadshare.protocol.udp;

import kadshare.config.NodeConfig;
import kadshare.dht.Contact;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderStore;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class UdpTransportTest {
    // Verifies a valid inbound PING receives a matching PONG and updates routing.
    @Test
    void repliesPongToPing() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();

        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE,
                "127.0.0.1",
                port,
                4001,
                "127.0.0.1",
                8080,
                "",
                20,
                2_000,
                1,
                Path.of("target", "test-data"));

        RoutingTable routingTable = new RoutingTable(serverId, config.dhtK());

        try (UdpTransport transport = new UdpTransport(config, serverId, routingTable);
             DatagramSocket client = new DatagramSocket()) {

            transport.start();
            client.setSoTimeout(1_000);

            KdpFrame ping = new KdpFrame(
                    KdpMessageType.PING,
                    123L,
                    NodeId.random(),
                    new byte[0]);

            byte[] out = KdpFrameCodec.encode(ping);
            DatagramPacket request = new DatagramPacket(
                    out, out.length,
                    InetAddress.getByName("127.0.0.1"), port);

            client.send(request);

            byte[] in = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket response = new DatagramPacket(in, in.length);
            client.receive(response);

            KdpFrame pong = KdpFrameCodec.decode(
                    response.getData(), response.getLength());

            assertEquals(KdpMessageType.PONG, pong.type());
            assertEquals(ping.rpcId(), pong.rpcId());
            assertEquals(serverId, pong.senderId());
            assertEquals(0, pong.payload().length);
            assertEquals(ping.senderId(), routingTable.closestTo(ping.senderId(), 1)
                    .getFirst().nodeId());
        }
    }

    // Verifies closing the transport releases its UDP port.
    @Test
    void closeReleasesUdpPort() throws Exception {
        int port = freeUdpPort();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE,
                "127.0.0.1",
                port,
                4001,
                "127.0.0.1",
                8080,
                "",
                20,
                2_000,
                1,
                Path.of("target", "test-data"));

        NodeId nodeId = NodeId.random();
        RoutingTable routingTable = new RoutingTable(nodeId, config.dhtK());

        try (UdpTransport transport =
                    new UdpTransport(config, nodeId, routingTable)) {
            transport.start();
            transport.close();

            try (DatagramSocket rebound = new DatagramSocket(
                    new InetSocketAddress("127.0.0.1", port))) {
                assertEquals(port, rebound.getLocalPort());
            }
        }
    }

    // Verifies a valid PONG is forwarded with its source endpoint.
    @Test
    void forwardsValidPongToResponseHandler() throws Exception {
        int port = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                "127.0.0.1", 8080, "", 20, 2_000, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());
        CountDownLatch received = new CountDownLatch(1);
        AtomicReference<KdpFrame> receivedFrame = new AtomicReference<>();
        AtomicReference<InetAddress> receivedAddress = new AtomicReference<>();
        AtomicInteger receivedPort = new AtomicInteger();

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket sender = new DatagramSocket(
                     new InetSocketAddress("127.0.0.1", 0))) {
            transport.setResponseHandler((frame, address, sourcePort) -> {
                receivedFrame.set(frame);
                receivedAddress.set(address);
                receivedPort.set(sourcePort);
                received.countDown();
            });
            transport.start();

            KdpFrame pong = new KdpFrame(
                    KdpMessageType.PONG, 456L, NodeId.random(), new byte[0]);
            sendFrame(sender, pong, port);

            assertTrue(received.await(1, TimeUnit.SECONDS),
                    "valid PONG should reach the response handler");
            assertEquals(KdpMessageType.PONG, receivedFrame.get().type());
            assertEquals(pong.rpcId(), receivedFrame.get().rpcId());
            assertEquals(pong.senderId(), receivedFrame.get().senderId());
            assertEquals(InetAddress.getByName("127.0.0.1"), receivedAddress.get());
            assertEquals(sender.getLocalPort(), receivedPort.get());
        }
    }

    // Verifies a PONG payload is rejected before invoking the response handler.
    @Test
    void dropsPongWithPayloadBeforeCallingResponseHandler() throws Exception {
        int port = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                "127.0.0.1", 8080, "", 20, 2_000, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());
        CountDownLatch handlerCalled = new CountDownLatch(1);

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket sender = new DatagramSocket(
                     new InetSocketAddress("127.0.0.1", 0))) {
            transport.setResponseHandler((frame, address, sourcePort) -> handlerCalled.countDown());
            transport.start();

            KdpFrame malformedPong = new KdpFrame(
                    KdpMessageType.PONG, 789L, NodeId.random(), new byte[] {1});
            sendFrame(sender, malformedPong, port);

            assertFalse(handlerCalled.await(300, TimeUnit.MILLISECONDS),
                    "PONG with a payload must be dropped");
        }
    }

    // Verifies inbound FIND_NODE returns contacts nearest to its target.
    @Test
    void repliesClosestContactsToFindNode() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                "127.0.0.1", 8080, "", 20, 2_000, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(serverId, config.dhtK());
        InetAddress loopback = InetAddress.getByName("127.0.0.1");
        Contact first = new Contact(NodeId.random(), (java.net.Inet4Address) loopback, 4_001);
        Contact second = new Contact(NodeId.random(), (java.net.Inet4Address) loopback, 4_002);
        routingTable.observe(first);
        routingTable.observe(second);

        try (UdpTransport transport = new UdpTransport(config, serverId, routingTable);
             DatagramSocket client = new DatagramSocket()) {
            transport.start();
            client.setSoTimeout(1_000);

            KdpFrame request = new KdpFrame(
                    KdpMessageType.FIND_NODE,
                    456L,
                    NodeId.random(),
                    FindNodePayloadCodec.encodeRequest(first.nodeId()));
            sendFrame(client, request, port);

            byte[] data = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket packet = new DatagramPacket(data, data.length);
            client.receive(packet);
            KdpFrame response = KdpFrameCodec.decode(packet.getData(), packet.getLength());
            FindNodePayloadCodec.FindNodeResponse payload =
                    FindNodePayloadCodec.decodeResponse(response.payload());

            assertEquals(KdpMessageType.FIND_NODE_RESP, response.type());
            assertEquals(request.rpcId(), response.rpcId());
            assertEquals(KdpStatus.OK, payload.status());
            assertTrue(payload.contacts().containsAll(List.of(first, second)));
        }
    }

    // Verifies FIND_VALUE returns live providers before falling back to contacts.
    @Test
    void repliesProvidersToFindValueWhenTheKeyIsKnown() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                "127.0.0.1", 8080, "", 20, 2_000, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(serverId, config.dhtK());
        ProviderStore providers = new ProviderStore(Duration.ofMinutes(1));
        NodeId key = NodeId.random();
        ProviderEntry provider = new ProviderEntry(
                NodeId.random(),
                (java.net.Inet4Address) InetAddress.getByName("127.0.0.1"),
                4_001);
        providers.publish(key, provider);

        try (UdpTransport transport = new UdpTransport(config, serverId, routingTable, providers);
             DatagramSocket client = new DatagramSocket()) {
            transport.start();
            client.setSoTimeout(1_000);
            KdpFrame request = new KdpFrame(
                    KdpMessageType.FIND_VALUE, 789L, NodeId.random(),
                    FindValuePayloadCodec.encodeRequest(key));
            sendFrame(client, request, port);

            byte[] data = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket packet = new DatagramPacket(data, data.length);
            client.receive(packet);
            KdpFrame response = KdpFrameCodec.decode(packet.getData(), packet.getLength());
            FindValuePayloadCodec.FindValueResponse payload =
                    FindValuePayloadCodec.decodeResponse(response.payload());

            assertEquals(KdpMessageType.FIND_VALUE_RESP, response.type());
            assertEquals(FindValuePayloadCodec.EntryKind.PROVIDER, payload.kind());
            assertEquals(List.of(provider), payload.providers());
        }
    }

    // Verifies inbound STORE grants a capped TTL and saves the sender-derived provider record.
    @Test
    void storesProviderFromInboundStoreRequest() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                "127.0.0.1", 8080, "", 20, 60, 2_000, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(serverId, config.dhtK());
        ProviderStore providers = new ProviderStore(Duration.ofMinutes(1));
        NodeId key = NodeId.random();
        NodeId senderId = NodeId.random();

        try (UdpTransport transport = new UdpTransport(config, serverId, routingTable, providers);
             DatagramSocket client = new DatagramSocket()) {
            transport.start();
            client.setSoTimeout(1_000);
            KdpFrame request = new KdpFrame(
                    KdpMessageType.STORE, 1_000L, senderId,
                    StorePayloadCodec.encodeRequest(key, 4_001, 120));
            sendFrame(client, request, port);

            byte[] data = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket packet = new DatagramPacket(data, data.length);
            client.receive(packet);
            KdpFrame response = KdpFrameCodec.decode(packet.getData(), packet.getLength());

            assertEquals(KdpMessageType.STORE_RESP, response.type());
            assertEquals(new StorePayloadCodec.StoreResponse(KdpStatus.OK, 60),
                    StorePayloadCodec.decodeResponse(response.payload()));
            assertEquals(List.of(new ProviderEntry(
                    senderId,
                    (java.net.Inet4Address) InetAddress.getByName("127.0.0.1"),
                    4_001)), providers.find(key, 1));
        }
    }

    private void sendFrame(DatagramSocket sender, KdpFrame frame, int port) throws IOException {
        byte[] data = KdpFrameCodec.encode(frame);
        sender.send(new DatagramPacket(
                data, data.length, InetAddress.getByName("127.0.0.1"), port));
    }

    @Test
    void malformedKnownRequestsReturnBadRequestWithoutUpdatingRouting() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();
        NodeId senderId = NodeId.random();
        NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE,
                "127.0.0.1", port, 4001, "127.0.0.1", 8080, "", 20,
                2_000, 1, Path.of("target", "test-data"));
        RoutingTable routing = new RoutingTable(serverId, config.dhtK());
        try (UdpTransport transport = new UdpTransport(config, serverId, routing);
             DatagramSocket client = new DatagramSocket()) {
            transport.start();
            client.setSoTimeout(1_000);
            long rpcId = 100;
            for (KdpMessageType type : List.of(KdpMessageType.PING, KdpMessageType.FIND_NODE,
                    KdpMessageType.FIND_VALUE, KdpMessageType.STORE)) {
                KdpFrame request = new KdpFrame(type, rpcId++, senderId, new byte[] {1});
                sendFrame(client, request, port);
                byte[] bytes = new byte[1201];
                DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
                client.receive(packet);
                KdpFrame response = KdpFrameCodec.decode(bytes, packet.getLength());
                assertEquals(KdpMessageType.ERROR, response.type());
                assertEquals(request.rpcId(), response.rpcId());
                assertEquals(serverId, response.senderId());
                assertEquals(1, response.payload().length);
                assertEquals(KdpStatus.BAD_REQUEST.wireValue(), Byte.toUnsignedInt(response.payload()[0]));
                assertTrue(routing.contactsSnapshot().isEmpty());
            }
            sendFrame(client, new KdpFrame(KdpMessageType.PING, rpcId, senderId, new byte[0]), port);
            byte[] bytes = new byte[1201];
            DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
            client.receive(packet);
            assertEquals(KdpMessageType.PONG, KdpFrameCodec.decode(bytes, packet.getLength()).type());
            assertEquals(1, routing.contactsSnapshot().size());
        }
    }

    @Test
    void dropsBadFramingUnknownVersionTypeAndMalformedResponsesWithoutErrorReplies() throws Exception {
        int port = freeUdpPort();
        NodeId serverId = NodeId.random();
        NodeId senderId = NodeId.random();
        NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE,
                "127.0.0.1", port, 4001, "127.0.0.1", 8080, "", 20,
                2_000, 1, Path.of("target", "test-data"));
        RoutingTable routing = new RoutingTable(serverId, config.dhtK());
        try (UdpTransport transport = new UdpTransport(config, serverId, routing);
             DatagramSocket client = new DatagramSocket()) {
            transport.start();
            client.setSoTimeout(150);
            byte[] valid = KdpFrameCodec.encode(
                    new KdpFrame(KdpMessageType.PING, 77, senderId, new byte[0]));
            byte[] badMagic = valid.clone();
            badMagic[0] = 0;
            byte[] badLength = valid.clone();
            badLength[45] = 1;
            byte[] badVersion = valid.clone();
            badVersion[2] = 2;
            byte[] badType = valid.clone();
            badType[3] = 0x70;
            byte[] badPong = KdpFrameCodec.encode(
                    new KdpFrame(KdpMessageType.PONG, 77, senderId, new byte[] {1}));
            byte[] badError = KdpFrameCodec.encode(
                    new KdpFrame(KdpMessageType.ERROR, 77, senderId, new byte[] {0}));
            for (byte[] bytes : List.of(badMagic, badLength, badVersion, badType,
                    new byte[10], new byte[1201], badPong, badError)) {
                client.send(new DatagramPacket(bytes, bytes.length,
                        InetAddress.getByName("127.0.0.1"), port));
                byte[] reply = new byte[1201];
                assertThrows(SocketTimeoutException.class,
                        () -> client.receive(new DatagramPacket(reply, reply.length)));
            }
            assertTrue(routing.contactsSnapshot().isEmpty());
            sendFrame(client, new KdpFrame(KdpMessageType.PING, 78, senderId, new byte[0]), port);
            client.setSoTimeout(1_000);
            byte[] bytes = new byte[1201];
            DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
            client.receive(packet);
            KdpFrame response = KdpFrameCodec.decode(bytes, packet.getLength());
            assertEquals(KdpMessageType.PONG, response.type());
            assertEquals(78, response.rpcId());
        }
    }

    private int freeUdpPort() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Test
    void transportCannotRestartOrStartAfterClose() throws Exception {
        int port = freeUdpPort();
        NodeId id = NodeId.random();
        NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE,
                "127.0.0.1", port, 4001, "127.0.0.1", 8080, "", 20,
                2_000, 1, Path.of("target", "test-data"));
        try (UdpTransport transport = new UdpTransport(config, id, new RoutingTable(id, 20))) {
            transport.start();
            assertThrows(IllegalStateException.class, transport::start);
            transport.close();
            assertThrows(IllegalStateException.class, transport::start);
        }
        try (UdpTransport transport = new UdpTransport(config, id, new RoutingTable(id, 20))) {
            transport.close();
            assertThrows(IllegalStateException.class, transport::start);
        }
    }
}
