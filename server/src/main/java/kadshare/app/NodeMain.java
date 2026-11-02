package kadshare.app;

import kadshare.config.NodeConfig;
import kadshare.api.ApiServer;
import kadshare.dht.ProviderStore;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.transfer.Downloader;
import kadshare.transfer.DhtDownloader;
import kadshare.transfer.JobRegistry;
import kadshare.transfer.UploadService;
import kadshare.transfer.ProviderPublisher;
import kadshare.dht.DhtNode;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.dht.RoutingTable;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderRepublisher;
import kadshare.model.NodeId;
import kadshare.protocol.udp.UdpTransport;
import kadshare.protocol.tcp.TcpServer;
import kadshare.storage.ChunkStore;
import kadshare.storage.DownloadJobStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileRecovery;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestStore;

import java.net.InetAddress;
import java.net.Inet4Address;
import java.net.UnknownHostException;
import java.time.Duration;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

public final class NodeMain {
    private NodeMain() {
    }

    public static void main(String[] args) {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tF %1$tT %4$s %5$s%n");
        var logLevel = NodeConfig.logLevelFromEnvironment();
        java.util.logging.Logger.getLogger("kadshare").setLevel(logLevel);
        for (var handler : java.util.logging.Logger.getLogger("").getHandlers()) {
            handler.setLevel(logLevel);
        }
        NodeConfig config = NodeConfig.fromEnvironment();
        NodeId nodeId;
        try {
            nodeId = NodeIdStore.loadOrCreate(config.dataDirectory());
        } catch (IOException exception) {
            throw new IllegalStateException("Could not load or persist node ID", exception);
        }
        FileCommitService fileCommitService;
        ManifestStore manifests;
        ChunkStore chunks;
        DownloadJobStore jobStore;
        TcpServer tcpServer;
        try {
            manifests = new ManifestStore(config.dataDirectory());
            chunks = new ChunkStore(config.dataDirectory());
            jobStore = new DownloadJobStore(config.dataDirectory());
            fileCommitService = recoverStorage(config.dataDirectory(), manifests, chunks);
            tcpServer = new TcpServer(config, manifests, chunks, fileCommitService);
        } catch (IOException exception) {
            throw new IllegalStateException("Could not recover local storage", exception);
        }
        RoutingTable routingTable = new RoutingTable(nodeId, config.dhtK());
        ProviderStore providers = new ProviderStore(Duration.ofSeconds(config.providerTtlSeconds()));
        ProviderEntry localProvider = new ProviderEntry(nodeId, providerAddress(config), config.tcpPort());
        UdpTransport transport = new UdpTransport(config, nodeId, routingTable, providers);
        RpcClient rpcClient = new RpcClient(config, nodeId, transport);
        transport.setResponseHandler(rpcClient);
        routingTable.enableProbing(rpcClient);
        LookupEngine lookup = new LookupEngine(config, nodeId, routingTable, rpcClient);
        ProviderRepublisher republisher = new ProviderRepublisher(
                config, fileCommitService::verifiedCompleteKeys, providers, localProvider, lookup, rpcClient);
        DhtNode dhtNode = new DhtNode(config, nodeId, routingTable, rpcClient, lookup, republisher);

        Downloader downloader = new Downloader(manifests, chunks, fileCommitService, new ChunkClient(config));
        JobRegistry jobs = new JobRegistry(new DhtDownloader(nodeId, providers, lookup, downloader, fileCommitService), jobStore);
        ApiServer api = new ApiServer(config, jobs, fileCommitService,
                () -> dhtNode.state() == DhtNode.State.JOINED,
                new UploadService(manifests, chunks, fileCommitService),
                new ProviderPublisher(config, lookup, rpcClient, fileCommitService));

        try {
            JobRegistry.RecoveryReport recoveredJobs = jobs.recover(manifests, chunks, fileCommitService);
            System.out.println("Download jobs recovered: " + recoveredJobs.restoredJobs()
                    + ", ignored metadata: " + recoveredJobs.ignoredFiles().size());
            transport.start();
            tcpServer.start();
            api.start();
        } catch (IOException exception) {
            api.close();
            jobs.close();
            tcpServer.close();
            dhtNode.close();
            routingTable.close();
            rpcClient.close();
            transport.close();
            throw new IllegalStateException(
                    "Could not start UDP/TCP/HTTP listeners on ports "
                            + config.udpPort() + "/" + config.tcpPort() + "/" + config.httpPort(),
                    exception);
        }

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    api.close();
                    jobs.close();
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
            api.close();
            jobs.close();
            tcpServer.close();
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
