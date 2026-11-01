package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.dht.DhtNode;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileRecovery;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestStore;

import java.net.SocketException;
import java.io.IOException;
import java.nio.file.Path;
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
        FileCommitService fileCommitService;
        try {
            fileCommitService = recoverStorage(config.dataDirectory());
        } catch (IOException exception) {
            throw new IllegalStateException("Could not recover local storage", exception);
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

    static FileCommitService recoverStorage(Path dataDirectory) throws IOException {
        ManifestStore manifests = new ManifestStore(dataDirectory);
        ChunkStore chunks = new ChunkStore(dataDirectory);
        FileStateStore states = new FileStateStore(dataDirectory);
        FileCommitService commits = new FileCommitService(manifests, chunks, states);
        FileRecovery.Report report = new FileRecovery(dataDirectory, commits).recover();
        System.out.println("Storage recovered: " + report.verifiedFiles().size() + " verified, "
                + report.failedFiles().size() + " incomplete or invalid, "
                + report.ignoredEntries().size() + " ignored");
        for (FileRecovery.FileFailure failure : report.failedFiles()) {
            System.err.println("Storage file needs attention: " + failure.fileId().hex()
                    + " - " + failure.cause().getMessage());
        }
        return commits;
    }

}
