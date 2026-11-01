package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.dht.DhtNode;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.dht.ProviderStore;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderRepublisher;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;

import java.net.SocketException;
import java.net.InetAddress;
import java.net.Inet4Address;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

public final class NodeMain {
    private NodeMain() {
    }

    public static void main(String[] args) {
        NodeConfig config = NodeConfig.fromEnvironment();
        NodeId nodeId = NodeId.random();
        RoutingTable routingTable = new RoutingTable(nodeId, config.dhtK());
        ProviderStore providers = new ProviderStore(Duration.ofSeconds(config.providerTtlSeconds()));
        ProviderEntry localProvider = new ProviderEntry(nodeId, providerAddress(config), config.tcpPort());
        UdpTransport transport = new UdpTransport(config, nodeId, routingTable, providers);
        RpcClient rpcClient = new RpcClient(config, nodeId, transport);
        transport.setResponseHandler(rpcClient);
        routingTable.enableProbing(rpcClient);
        LookupEngine lookup = new LookupEngine(config, nodeId, routingTable, rpcClient);
        // Storage/COMMIT_FILE will supply verified keys; never advertise files from staging.
        ProviderRepublisher republisher = new ProviderRepublisher(
                config, Set::of, providers, localProvider, lookup, rpcClient);
        DhtNode dhtNode = new DhtNode(config, nodeId, routingTable, rpcClient, lookup, republisher);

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

    private static Inet4Address providerAddress(NodeConfig config) {
        try {
            InetAddress address = InetAddress.getByName(config.bindAddress());
            if (address.isAnyLocalAddress()) {
                address = InetAddress.getLocalHost();
            }
            if (address instanceof Inet4Address ipv4) {
                return ipv4;
            }
            throw new IllegalStateException("Provider requires an IPv4 address");
        } catch (UnknownHostException exception) {
            throw new IllegalStateException("Cannot resolve local provider address", exception);
        }
    }
}
