package kadshare.dht;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RpcClientTest {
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
