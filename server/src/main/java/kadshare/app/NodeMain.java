package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.dht.DhtNode;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;

import java.net.SocketException;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;

public final class NodeMain {
    private NodeMain() {
    }

    public static void main(String[] args) {
        NodeConfig config = NodeConfig.fromEnvironment();
        NodeId nodeId;
        try {
            nodeId = NodeIdStore.loadOrCreate(config.dataDirectory());
        } catch (IOException exception) {
            throw new IllegalStateException("Could not load or persist node ID", exception);
        }
        RoutingTable routingTable = new RoutingTable(nodeId, config.dhtK());
        UdpTransport transport = new UdpTransport(config, nodeId, routingTable);
        RpcClient rpcClient = new RpcClient(config, nodeId, transport);
        transport.setResponseHandler(rpcClient);
        routingTable.enableProbing(rpcClient);
        LookupEngine lookup = new LookupEngine(config, nodeId, routingTable, rpcClient);
        DhtNode dhtNode = new DhtNode(config, nodeId, routingTable, rpcClient, lookup);

        try {
            transport.start();
        } catch (SocketException exception) {
            routingTable.close();
            rpcClient.close();
            transport.close();
            throw new IllegalStateException(
                    "Could not bind UDP port " + config.udpPort(),
                    exception);
        }

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    dhtNode.close();
                    routingTable.close();
                    rpcClient.close();
                    transport.close();
                }, "kadshare-shutdown"));

        System.out.println("KadShare node started: " + nodeId);
        System.out.println("Listening on UDP "
                + config.bindAddress() + ":" + config.udpPort());

        try {
            dhtNode.start();
            new CountDownLatch(1).await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            dhtNode.close();
            routingTable.close();
            rpcClient.close();
            transport.close();
        }
    }
}
