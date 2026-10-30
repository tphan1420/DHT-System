package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;

import java.net.SocketException;
import java.util.concurrent.CountDownLatch;

public final class NodeMain {
    private NodeMain() {
    }

    public static void main(String[] args) {
        NodeConfig config = NodeConfig.fromEnvironment();
        NodeId nodeId = NodeId.random();
        RoutingTable routingTable = new RoutingTable(nodeId, config.dhtK());
        UdpTransport transport = new UdpTransport(config, nodeId, routingTable);
        RpcClient rpcClient = new RpcClient(config, nodeId, transport);
        transport.setResponseHandler(rpcClient);

        try {
            transport.start();
        } catch (SocketException exception) {
            rpcClient.close();
            transport.close();
            throw new IllegalStateException(
                    "Could not bind UDP port " + config.udpPort(),
                    exception);
        }

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    rpcClient.close();
                    transport.close();
                }, "kadshare-shutdown"));

        System.out.println("KadShare node started: " + nodeId);
        System.out.println("Listening on UDP "
                + config.bindAddress() + ":" + config.udpPort());

        try {
            new CountDownLatch(1).await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            rpcClient.close();
            transport.close();
        }
    }
}
