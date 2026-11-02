package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.api.ApiServer;
import kadshare.transfer.UploadService;
import kadshare.transfer.ProviderPublisher;
import kadshare.dht.DhtNode;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;
import kadshare.protocol.tcp.TcpServer;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileRecovery;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestStore;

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
        TcpServer tcpServer;
        UploadService uploads;
        try {
            ManifestStore manifests = new ManifestStore(config.dataDirectory());
            ChunkStore chunks = new ChunkStore(config.dataDirectory());
            fileCommitService = recoverStorage(config.dataDirectory(), manifests, chunks);
            tcpServer = new TcpServer(config, manifests, chunks, fileCommitService);
            uploads = new UploadService(manifests, chunks, fileCommitService);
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
        ApiServer apiServer;
        try {
            apiServer = new ApiServer(config, uploads,
                    new ProviderPublisher(config, lookup, rpcClient, fileCommitService),
                    () -> dhtNode.state() == DhtNode.State.JOINED);
        } catch (IOException exception) {
            tcpServer.close();
            routingTable.close();
            rpcClient.close();
            transport.close();
            throw new IllegalStateException("Could not bind HTTP listener", exception);
        }

        try {
            transport.start();
            tcpServer.start();
            apiServer.start();
        } catch (IOException exception) {
            apiServer.close();
            tcpServer.close();
            routingTable.close();
            rpcClient.close();
            transport.close();
            throw new IllegalStateException(
                    "Could not start UDP/TCP listeners on ports "
                            + config.udpPort() + "/" + config.tcpPort(),
                    exception);
        }

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    apiServer.close();
                    tcpServer.close();
                    dhtNode.close();
                    routingTable.close();
                    rpcClient.close();
                    transport.close();
                }, "kadshare-shutdown"));

        System.out.println("KadShare node started: " + nodeId);
        System.out.println("Listening on UDP "
                + config.bindAddress() + ":" + config.udpPort());

        System.out.println("Listening on TCP "
                + config.bindAddress() + ":" + config.tcpPort());
        System.out.println("Listening on HTTP " + config.httpBindAddress() + ":" + config.httpPort());

        try {
            dhtNode.start();
            new CountDownLatch(1).await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            apiServer.close();
            tcpServer.close();
            dhtNode.close();
            routingTable.close();
            rpcClient.close();
            transport.close();
        }
    }

    static FileCommitService recoverStorage(Path dataDirectory) throws IOException {
        return recoverStorage(dataDirectory, new ManifestStore(dataDirectory), new ChunkStore(dataDirectory));
    }

    private static FileCommitService recoverStorage(Path dataDirectory, ManifestStore manifests,
                                                   ChunkStore chunks) throws IOException {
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
