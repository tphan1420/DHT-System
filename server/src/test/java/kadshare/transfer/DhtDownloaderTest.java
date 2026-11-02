package kadshare.transfer;

import kadshare.config.NodeConfig;
import kadshare.dht.Contact;
import kadshare.dht.LookupEngine;
import kadshare.dht.LookupTimeoutException;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderStore;
import kadshare.dht.RoutingTable;
import kadshare.dht.RpcClient;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.NodeId;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.protocol.tcp.TcpServer;
import kadshare.protocol.udp.UdpTransport;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestStore;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class DhtDownloaderTest {
    @Test
    void uncommittedLocalFileCompletesWithoutProvidersOrWorkingDht() throws Exception {
        byte[] bytes = {1, 2, 3};
        try (Node source = new Node("source"); Node target = new Node("target")) {
            Manifest manifest = prepare(source, bytes);
            target.manifests.put(manifest);
            target.chunks.put(manifest, 0, new java.io.ByteArrayInputStream(bytes), bytes.length);
            assertFalse(target.commits.isVerifiedComplete(manifest.fileId()));
            target.udp.close();
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertTrue(target.commits.isVerifiedComplete(manifest.fileId()));
            assertContent(target, manifest, bytes);
        }
    }

    @TempDir Path temporary;

    private Inet4Address loopback() throws Exception {
        return (Inet4Address) InetAddress.getByName("127.0.0.1");
    }

    private int udpPort() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(new InetSocketAddress(loopback(), 0))) {
            return socket.getLocalPort();
        }
    }

    private int tcpPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 1, loopback())) {
            return socket.getLocalPort();
        }
    }

    private final class Node implements AutoCloseable {
        private final NodeId id = NodeId.random();
        private final NodeConfig config;
        private final ProviderStore providers = new ProviderStore(Duration.ofHours(1));
        private final RoutingTable routing;
        private final UdpTransport udp;
        private final RpcClient rpc;
        private final LookupEngine lookup;
        private final Path root;
        private final ManifestStore manifests;
        private final ChunkStore chunks;
        private final FileCommitService commits;
        private final TcpServer tcp;
        private final DhtDownloader downloads;

        Node(String name) throws Exception {
            this(name, 2000, 200);
        }

        Node(String name, int lookupBudgetMs, int rpcTimeoutMs) throws Exception {
            root = temporary.resolve(name);
            config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", udpPort(), tcpPort(),
                    "127.0.0.1", 8080, "", 20, 86400, rpcTimeoutMs, 0,
                    256, 3, lookupBudgetMs, root);
            manifests = new ManifestStore(root);
            chunks = new ChunkStore(root);
            commits = new FileCommitService(manifests, chunks, new FileStateStore(root));
            tcp = new TcpServer(config, manifests, chunks, commits);
            routing = new RoutingTable(id, config.dhtK());
            udp = new UdpTransport(config, id, routing, providers);
            rpc = new RpcClient(config, id, udp);
            udp.setResponseHandler(rpc);
            lookup = new LookupEngine(config, id, routing, rpc);
            downloads = new DhtDownloader(id, providers, lookup,
                    new Downloader(manifests, chunks, commits, new ChunkClient()), commits);
            try {
                udp.start();
                tcp.start();
            } catch (Exception | Error exception) {
                close();
                throw exception;
            }
        }

        Contact contact() throws Exception {
            return new Contact(id, loopback(), config.udpPort());
        }

        @Override
        public void close() {
            tcp.close();
            routing.close();
            rpc.close();
            udp.close();
        }
    }

    private Manifest prepare(Node source, byte[] bytes) throws Exception {
        Path original = Files.createTempFile(temporary, "original-", ".bin");
        Files.write(original, bytes);
        var built = ManifestBuilder.build(original, temporary.resolve("staging-" + original.getFileName()));
        Manifest manifest = built.manifest();
        source.manifests.put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                source.chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        source.commits.commit(manifest.fileId());
        return manifest;
    }

    private void publish(Node source, Node holder, Manifest manifest) throws Exception {
        source.rpc.store(holder.contact(), new NodeId(manifest.fileId().toBytes()), source.config.tcpPort(), 3600);
    }

    private void assertContent(Node node, Manifest manifest, byte[] expected) throws Exception {
        ByteArrayOutputStream assembled = new ByteArrayOutputStream();
        for (int index = 0; index < manifest.chunkCount(); index++) {
            assembled.write(node.chunks.readVerified(manifest, index));
        }
        assertArrayEquals(expected, assembled.toByteArray());
        Path downloaded = Files.createTempFile(temporary, "download-", ".bin");
        Files.write(downloaded, assembled.toByteArray());
        assertEquals(manifest.fileId().hex(), HashUtils.sha256(downloaded));
    }

    @Test
    void findsPublishedProviderOverUdpThenDownloadsFileOverTcp() throws Exception {
        byte[] original = new byte[600_000];
        new Random(77).nextBytes(original);
        try (Node source = new Node("source"); Node holder = new Node("holder"); Node target = new Node("target")) {
            Manifest manifest = prepare(source, original);
            publish(source, holder, manifest);
            target.routing.observe(holder.contact());
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertTrue(target.commits.isVerifiedComplete(manifest.fileId()));
            assertContent(target, manifest, original);
        }
    }

    @Test
    void usesProviderRecordsHeldLocallyEvenWhenRemoteLookupHasNone() throws Exception {
        byte[] original = {1, 2, 3};
        try (Node source = new Node("source"); Node target = new Node("target")) {
            Manifest manifest = prepare(source, original);
            publish(source, target, manifest);
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertContent(target, manifest, original);
        }
    }

    @Test
    void noProvidersIsDifferentFromHavingRoutingContacts() throws Exception {
        try (Node holder = new Node("holder"); Node target = new Node("target")) {
            target.routing.observe(holder.contact());
            assertThrows(DhtDownloader.NoProvidersException.class,
                    () -> target.downloads.download(new FileId("a".repeat(64))));
            assertFalse(Files.exists(target.root.resolve("files")));
        }
    }

    @Test
    void doesNotSelectItsOwnProviderRecord() throws Exception {
        try (Node target = new Node("target")) {
            FileId id = new FileId("a".repeat(64));
            target.providers.publish(new NodeId(id.toBytes()), new ProviderEntry(target.id,
                    loopback(), target.config.tcpPort()));
            assertThrows(DhtDownloader.NoProvidersException.class, () -> target.downloads.download(id));
        }
    }

    @Test
    void usesPartialProvidersWhenLookupBudgetExpires() throws Exception {
        byte[] bytes = {1, 2, 3};
        try (Node source = new Node("source"); Node holder = new Node("holder");
             Node target = new Node("target", 250, 2000);
             DatagramSocket silentPeer = new DatagramSocket(new InetSocketAddress(loopback(), 0))) {
            Manifest manifest = prepare(source, bytes);
            publish(source, holder, manifest);
            target.routing.observe(holder.contact());
            target.routing.observe(new Contact(NodeId.random(), loopback(), silentPeer.getLocalPort()));
            LookupTimeoutException partial = assertThrows(LookupTimeoutException.class,
                    () -> target.lookup.findProviders(new NodeId(manifest.fileId().toBytes())));
            assertTrue(partial.partialProviders().stream().anyMatch(entry -> entry.nodeId().equals(source.id)));
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertContent(target, manifest, bytes);
        }
    }

    @Test
    void usesLocalProviderWhenRemoteLookupTimesOutWithoutPartialProviders() throws Exception {
        byte[] bytes = {1, 2, 3};
        try (Node source = new Node("source"); Node target = new Node("target", 150, 2000);
             DatagramSocket silentPeer = new DatagramSocket(new InetSocketAddress(loopback(), 0))) {
            Manifest manifest = prepare(source, bytes);
            target.providers.publish(new NodeId(manifest.fileId().toBytes()),
                    new ProviderEntry(source.id, loopback(), source.config.tcpPort()));
            target.routing.observe(new Contact(NodeId.random(), loopback(), silentPeer.getLocalPort()));
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertContent(target, manifest, bytes);
        }
    }

    @Test
    void keepsAlternativeEndpointWhenLocallyCachedProviderAddressIsStale() throws Exception {
        byte[] bytes = {1, 2, 3};
        try (Node source = new Node("source"); Node holder = new Node("holder"); Node target = new Node("target")) {
            Manifest manifest = prepare(source, bytes);
            publish(source, holder, manifest);
            target.providers.publish(new NodeId(manifest.fileId().toBytes()),
                    new ProviderEntry(source.id, loopback(), tcpPort()));
            target.routing.observe(holder.contact());
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertContent(target, manifest, bytes);
        }
    }

    @Test
    void preservesTimeoutWhenThereAreNoUsableProviders() throws Exception {
        try (Node target = new Node("target", 150, 2000);
             DatagramSocket silentPeer = new DatagramSocket(new InetSocketAddress(loopback(), 0))) {
            target.routing.observe(new Contact(NodeId.random(), loopback(), silentPeer.getLocalPort()));
            assertThrows(LookupTimeoutException.class,
                    () -> target.downloads.download(new FileId("a".repeat(64))));
            assertFalse(Files.exists(target.root.resolve("files")));
        }
    }

    @Test
    void propagatesLookupInterruptionEvenIfLocalProviderRecordsExist() throws Exception {
        try (Node source = new Node("source"); Node target = new Node("target")) {
            Manifest manifest = prepare(source, new byte[] {1, 2, 3});
            target.providers.publish(new NodeId(manifest.fileId().toBytes()),
                    new ProviderEntry(source.id, loopback(), source.config.tcpPort()));
            try {
                Thread.currentThread().interrupt();
                assertThrows(InterruptedException.class, () -> target.downloads.download(manifest.fileId()));
            } finally {
                Thread.interrupted();
            }
            assertFalse(target.commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @Test
    void alreadyCompleteLocalFileDoesNotRequireWorkingDht() throws Exception {
        byte[] bytes = {1, 2, 3};
        try (Node target = new Node("target")) {
            Manifest manifest = prepare(target, bytes);
            target.udp.close();
            assertEquals(manifest, target.downloads.download(manifest.fileId()));
            assertContent(target, manifest, bytes);
            Path chunk = target.root.resolve("files").resolve(manifest.fileId().hex())
                    .resolve("chunks/00000000.chunk");
            Files.write(chunk, new byte[] {1, 0, 3});
            assertThrows(ChunkStore.CorruptChunkException.class,
                    () -> target.downloads.download(manifest.fileId()));
            assertFalse(target.commits.isVerifiedComplete(manifest.fileId()));
        }
    }
}
