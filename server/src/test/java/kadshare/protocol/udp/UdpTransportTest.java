package kadshare.protocol.udp;

import kadshare.config.NodeConfig;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

class UdpTransportTest {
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
    private int freeUdpPort() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
