package kadshare.dht;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import kadshare.config.NodeConfig;
import kadshare.dht.ProviderEntry;
import kadshare.model.NodeId;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpStatus;
import kadshare.protocol.udp.FindNodePayloadCodec;
import kadshare.protocol.udp.FindValuePayloadCodec;
import kadshare.protocol.udp.StorePayloadCodec;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RpcClientTest {
    // Verifies one retry uses the same rpcId before completing with a timeout.
    @Test
    void retriesPingOnceThenCompletesExceptionallyOnTimeout() throws Exception {
        int localPort = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", localPort, 4001,
                "127.0.0.1", 8080, "", 20, 100, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket peerSocket = new DatagramSocket(
                     new InetSocketAddress("127.0.0.1", 0))) {
            RpcClient rpcClient = new RpcClient(config, localNodeId, transport);
            transport.setResponseHandler(rpcClient);
            transport.start();
            peerSocket.setSoTimeout(1_000);

            Contact peer = new Contact(
                    NodeId.random(),
                    (Inet4Address) InetAddress.getByName("127.0.0.1"),
                    peerSocket.getLocalPort());

            CompletableFuture<Void> result = rpcClient.ping(peer);

            KdpFrame firstPing = receiveFrame(peerSocket);
            KdpFrame retryPing = receiveFrame(peerSocket);

            assertEquals(KdpMessageType.PING, firstPing.type());
            assertEquals(firstPing.rpcId(), retryPing.rpcId());

            ExecutionException exception = assertThrows(
                    ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, exception.getCause());
        }
    }

    // Verifies a matching FIND_NODE response completes with its contacts.
    @Test
    void completesFindNodeWithContactsFromMatchingResponse() throws Exception {
        int localPort = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", localPort, 4001,
                "127.0.0.1", 8080, "", 20, 500, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket peerSocket = new DatagramSocket(
                     new InetSocketAddress("127.0.0.1", 0))) {
            NodeId peerId = NodeId.random();
            Contact peer = new Contact(
                    peerId,
                    (Inet4Address) InetAddress.getByName("127.0.0.1"),
                    peerSocket.getLocalPort());
            Contact returnedContact = new Contact(
                    NodeId.random(),
                    (Inet4Address) InetAddress.getByName("127.0.0.1"),
                    4_000);
            RpcClient rpcClient = new RpcClient(config, localNodeId, transport);
            transport.setResponseHandler(rpcClient);
            transport.start();
            peerSocket.setSoTimeout(1_000);

            NodeId target = NodeId.random();
            CompletableFuture<List<Contact>> result = rpcClient.findNode(peer, target);

            byte[] requestBytes = new byte[256];
            DatagramPacket requestPacket = new DatagramPacket(requestBytes, requestBytes.length);
            peerSocket.receive(requestPacket);
            KdpFrame request = KdpFrameCodec.decode(
                    requestPacket.getData(), requestPacket.getLength());

            assertEquals(KdpMessageType.FIND_NODE, request.type());
            assertEquals(target, FindNodePayloadCodec.decodeRequest(request.payload()));

            KdpFrame response = new KdpFrame(
                    KdpMessageType.FIND_NODE_RESP,
                    request.rpcId(),
                    peerId,
                    FindNodePayloadCodec.encodeResponse(List.of(returnedContact)));
            byte[] responseBytes = KdpFrameCodec.encode(response);
            peerSocket.send(new DatagramPacket(
                    responseBytes,
                    responseBytes.length,
                    requestPacket.getAddress(),
                    requestPacket.getPort()));

            assertEquals(List.of(returnedContact), result.get(1, TimeUnit.SECONDS));
        }
    }

    // Verifies a matching FIND_VALUE provider response completes with providers.
    @Test
    void completesFindValueWithProvidersFromMatchingResponse() throws Exception {
        int localPort = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", localPort, 4001,
                "127.0.0.1", 8080, "", 20, 500, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket peerSocket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            NodeId peerId = NodeId.random();
            Inet4Address loopback = (Inet4Address) InetAddress.getByName("127.0.0.1");
            Contact peer = new Contact(peerId, loopback, peerSocket.getLocalPort());
            ProviderEntry provider = new ProviderEntry(NodeId.random(), loopback, 4_001);
            RpcClient rpcClient = new RpcClient(config, localNodeId, transport);
            transport.setResponseHandler(rpcClient);
            transport.start();
            peerSocket.setSoTimeout(1_000);

            CompletableFuture<FindValuePayloadCodec.FindValueResponse> result =
                    rpcClient.findValue(peer, NodeId.random());
            byte[] requestBytes = new byte[256];
            DatagramPacket requestPacket = new DatagramPacket(requestBytes, requestBytes.length);
            peerSocket.receive(requestPacket);
            KdpFrame request = KdpFrameCodec.decode(requestPacket.getData(), requestPacket.getLength());
            KdpFrame response = new KdpFrame(
                    KdpMessageType.FIND_VALUE_RESP, request.rpcId(), peerId,
                    FindValuePayloadCodec.encodeProviders(List.of(provider)));
            byte[] responseBytes = KdpFrameCodec.encode(response);
            peerSocket.send(new DatagramPacket(
                    responseBytes, responseBytes.length,
                    requestPacket.getAddress(), requestPacket.getPort()));

            assertEquals(List.of(provider), result.get(1, TimeUnit.SECONDS).providers());
        }
    }

    // Verifies STORE completes with the TTL granted by a matching STORE_RESP.
    @Test
    void completesStoreWithGrantedTtl() throws Exception {
        int localPort = freeUdpPort();
        NodeId localNodeId = NodeId.random();
        NodeConfig config = new NodeConfig(
                NodeConfig.NodeMode.CREATE, "127.0.0.1", localPort, 4001,
                "127.0.0.1", 8080, "", 20, 500, 1,
                Path.of("target", "test-data"));
        RoutingTable routingTable = new RoutingTable(localNodeId, config.dhtK());

        try (UdpTransport transport = new UdpTransport(config, localNodeId, routingTable);
             DatagramSocket peerSocket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            NodeId peerId = NodeId.random();
            Contact peer = new Contact(peerId,
                    (Inet4Address) InetAddress.getByName("127.0.0.1"), peerSocket.getLocalPort());
            RpcClient rpcClient = new RpcClient(config, localNodeId, transport);
            transport.setResponseHandler(rpcClient);
            transport.start();
            peerSocket.setSoTimeout(1_000);

            NodeId key = NodeId.random();
            CompletableFuture<Integer> result = rpcClient.store(peer, key, 4_001, 120);
            KdpFrame request = receiveFrame(peerSocket);
            assertEquals(KdpMessageType.STORE, request.type());
            assertEquals(new StorePayloadCodec.StoreRequest(key, 4_001, 120),
                    StorePayloadCodec.decodeRequest(request.payload()));

            KdpFrame response = new KdpFrame(
                    KdpMessageType.STORE_RESP, request.rpcId(), peerId,
                    StorePayloadCodec.encodeResponse(KdpStatus.OK, 60));
            byte[] responseBytes = KdpFrameCodec.encode(response);
            peerSocket.send(new DatagramPacket(
                    responseBytes, responseBytes.length,
                    InetAddress.getByName("127.0.0.1"), localPort));

            assertEquals(60, result.get(1, TimeUnit.SECONDS));
        }
    }

    private KdpFrame receiveFrame(DatagramSocket socket) throws Exception {
        byte[] data = new byte[256];
        DatagramPacket packet = new DatagramPacket(data, data.length);
        socket.receive(packet);
        return KdpFrameCodec.decode(packet.getData(), packet.getLength());
    }

    private int freeUdpPort() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
