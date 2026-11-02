package kadshare.dht;

import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.nio.file.Path;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.NodeId;
import kadshare.model.Manifest;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileRecovery;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestStore;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(12)
class ProviderRepublisherTest {
    private static final FileId FILE = new FileId(FileId.EMPTY_SHA256);
    private static final NodeId KEY = new NodeId(FILE.toBytes());

    @Test
    void publishesRecoveredAndNewCommitsButExcludesIncompleteAndInvalidatedFiles(@TempDir Path data)
            throws Exception {
        ManifestStore manifests = new ManifestStore(data);
        ChunkStore chunks = new ChunkStore(data);
        Manifest recovered = prepare(data, manifests, chunks, new byte[] {1, 2, 3}, true);
        Manifest incomplete = prepare(data, manifests, chunks, new byte[] {4, 5, 6}, false);
        FileCommitService commits = new FileCommitService(manifests, chunks, new FileStateStore(data));
        FileRecovery.Report report = new FileRecovery(data, commits).recover();
        assertEquals(java.util.List.of(recovered.fileId()), report.verifiedFiles());
        assertEquals(Set.of(recovered.fileId()), commits.verifiedCompleteKeys());
        NodeId recoveredKey = new NodeId(recovered.fileId().toBytes());
        NodeId incompleteKey = new NodeId(incomplete.fileId().toBytes());

        try (Node publisher = new Node(10, 1, 200); Node remote = new Node(2, 1, 200)) {
            publisher.routing.observe(remote.contact());
            AtomicInteger snapshots = new AtomicInteger();
            try (ProviderRepublisher job = publisher.job(() -> {
                snapshots.incrementAndGet();
                return commits.verifiedCompleteKeys();
            })) {
                job.start(() -> true);
                await(() -> !remote.providers.find(recoveredKey, 20).isEmpty());
                Manifest added = prepare(data, manifests, chunks, new byte[] {7, 8, 9}, true);
                NodeId addedKey = new NodeId(added.fileId().toBytes());
                int before = snapshots.get();
                await(() -> snapshots.get() > before + 2);
                assertTrue(remote.providers.find(incompleteKey, 20).isEmpty());
                assertTrue(remote.providers.find(addedKey, 20).isEmpty());

                commits.commit(added.fileId());
                await(() -> !remote.providers.find(addedKey, 20).isEmpty());
                commits.invalidate(recovered.fileId());
                await(() -> publisher.providers.find(recoveredKey, 20).isEmpty());
                await(() -> remote.providers.find(recoveredKey, 20).isEmpty());
                assertFalse(remote.providers.find(addedKey, 20).isEmpty());
                assertTrue(remote.providers.find(incompleteKey, 20).isEmpty());
            }
            assertEquals(0, publisher.rpc.pendingRpcCount());
        }
    }

    private static Manifest prepare(Path data, ManifestStore manifests, ChunkStore chunks,
                                    byte[] bytes, boolean complete) throws Exception {
        Path source = Files.createTempFile(data, "source-", ".bin");
        Files.write(source, bytes);
        var built = ManifestBuilder.build(source, data.resolve("staging-" + source.getFileName()));
        manifests.put(built.manifest());
        if (complete) {
            for (int index = 0; index < built.manifest().chunkCount(); index++) {
                try (var input = Files.newInputStream(built.chunks().get(index))) {
                    chunks.put(built.manifest(), index, input, built.manifest().expectedChunkSize(index));
                }
            }
        }
        return built.manifest();
    }

    @Test
    void announcesVerifiedFileLocallyAndOverUdpWithoutAnnouncingOtherKeys() throws Exception {
        try (Node publisher = new Node(10, 1, 200); Node remote = new Node(10, 1, 200)) {
            publisher.routing.observe(remote.contact());
            publisher.keys.add(FILE);
            try (ProviderRepublisher job = publisher.job(publisher.keys::streamSet)) {
                job.start(() -> true);
                await(() -> !remote.providers.find(KEY, 20).isEmpty());
                ProviderEntry entry = remote.providers.find(KEY, 20).getFirst();
                assertEquals(publisher.id, entry.nodeId());
                assertEquals(publisher.address, entry.address());
                assertEquals(publisher.config.tcpPort(), entry.tcpPort());
                assertFalse(publisher.providers.find(KEY, 20).isEmpty());
                assertTrue(remote.providers.find(NodeId.random(), 20).isEmpty());
                await(() -> publisher.rpc.pendingRpcCount() == 0);
            }
        }
    }

    @Test
    void renewsAllFilesEachConfiguredCycle() throws Exception {
        try (Node publisher = new Node(10, 1, 200); Node remote = new Node(2, 1, 200)) {
            publisher.routing.observe(remote.contact());
            publisher.keys.add(FILE);
            FileId second = new FileId("1".repeat(64));
            NodeId secondKey = new NodeId(second.toBytes());
            publisher.keys.add(second);
            try (ProviderRepublisher job = publisher.job(publisher.keys::streamSet)) {
                job.start(() -> true);
                await(() -> !remote.providers.find(KEY, 20).isEmpty()
                        && !remote.providers.find(secondKey, 20).isEmpty());
                Thread.sleep(2300);
                assertFalse(remote.providers.find(KEY, 20).isEmpty(), "The first granted TTL has expired");
                assertFalse(remote.providers.find(secondKey, 20).isEmpty());
            }
        }
    }

    @Test
    void shorterRemoteTtlDoesNotChangeCommonCycle() throws Exception {
        try (Node publisher = new Node(10, 4, 200); Node remote = new Node(2, 1, 200)) {
            publisher.routing.observe(remote.contact());
            publisher.keys.add(FILE);
            try (ProviderRepublisher job = publisher.job(publisher.keys::streamSet)) {
                job.start(() -> true);
                await(() -> !remote.providers.find(KEY, 20).isEmpty());
                Thread.sleep(2300);
                assertTrue(remote.providers.find(KEY, 20).isEmpty(),
                        "A shorter granted TTL must not trigger an earlier round");
                await(() -> !remote.providers.find(KEY, 20).isEmpty());
            }
        }
    }

    @Test
    void waitsBeforeFirstSnapshotAndShutdownInterruptsSleep() throws Exception {
        try (Node publisher = new Node(10, 1, 200)) {
            java.util.concurrent.atomic.AtomicLong firstSnapshot = new java.util.concurrent.atomic.AtomicLong();
            long started = System.nanoTime();
            try (ProviderRepublisher job = publisher.job(() -> {
                firstSnapshot.compareAndSet(0, System.nanoTime());
                return Set.of();
            })) {
                job.start(() -> true);
                await(() -> firstSnapshot.get() != 0);
                assertTrue(firstSnapshot.get() - started >= TimeUnit.SECONDS.toNanos(1),
                        "Even the first round must wait the configured interval");
                assertTimeoutPreemptively(Duration.ofSeconds(2), job::close);
                assertEquals(0, publisher.rpc.pendingRpcCount());
            }
        }
    }

    @Test
    void fullPeerDoesNotBlockHealthyPeerAndNextRoundCanRecover() throws Exception {
        try (Node publisher = new Node(4, 1, 200);
             Node full = new Node(10, 1, 200);
             Node healthy = new Node(10, 1, 200)) {
            ProviderEntry removable = new ProviderEntry(NodeId.random(), full.address, 4001);
            full.providers.publish(KEY, removable);
            for (int index = 1; index < ProviderStore.MAX_PROVIDERS_PER_KEY; index++) {
                full.providers.publish(KEY, new ProviderEntry(NodeId.random(), full.address, 4001));
            }
            publisher.routing.observe(full.contact());
            publisher.routing.observe(healthy.contact());
            publisher.keys.add(FILE);
            try (ProviderRepublisher job = publisher.job(publisher.keys::streamSet)) {
                job.start(() -> true);
                await(() -> !healthy.providers.find(KEY, 50).isEmpty());
                assertTrue(full.providers.find(KEY, 50).stream()
                        .noneMatch(provider -> provider.nodeId().equals(publisher.id)));
                full.providers.remove(KEY, removable.nodeId());
                await(() -> full.providers.find(KEY, 50).stream()
                        .anyMatch(provider -> provider.nodeId().equals(publisher.id)));
            }
        }
    }

    @Test
    void removingVerifiedKeyStopsRenewalAndRemovesOnlyOwnLocalRecord() throws Exception {
        try (Node publisher = new Node(10, 1, 200); Node remote = new Node(2, 1, 200)) {
            publisher.routing.observe(remote.contact());
            publisher.keys.add(FILE);
            try (ProviderRepublisher job = publisher.job(publisher.keys::streamSet)) {
                job.start(() -> true);
                await(() -> !remote.providers.find(KEY, 20).isEmpty());
                ProviderEntry other = new ProviderEntry(remote.id, remote.address, 4001);
                publisher.providers.publish(KEY, other);
                publisher.keys.clear();
                await(() -> publisher.providers.find(KEY, 20).equals(java.util.List.of(other)));
                await(() -> remote.providers.find(KEY, 20).isEmpty());
            }
        }
    }

    @Test
    void disconnectedNodePublishesOnNextCycleAfterJoining() throws Exception {
        try (Node publisher = new Node(10, 1, 200)) {
            AtomicBoolean joined = new AtomicBoolean();
            AtomicInteger snapshots = new AtomicInteger();
            publisher.keys.add(FILE);
            try (ProviderRepublisher job = publisher.job(() -> {
                snapshots.incrementAndGet();
                return publisher.keys.streamSet();
            })) {
                job.start(joined::get);
                await(() -> snapshots.get() >= 2);
                assertTrue(publisher.providers.find(KEY, 20).isEmpty());
                joined.set(true);
                await(() -> !publisher.providers.find(KEY, 20).isEmpty());
            }
        }
    }

    @Test
    void emptySourceNeverAdvertisesOrSendsRpc() throws Exception {
        try (Node publisher = new Node(10, 1, 200); Node remote = new Node(10, 1, 200)) {
            publisher.routing.observe(remote.contact());
            AtomicInteger snapshots = new AtomicInteger();
            try (ProviderRepublisher job = publisher.job(() -> {
                snapshots.incrementAndGet();
                return Set.of();
            })) {
                job.start(() -> true);
                await(() -> snapshots.get() >= 2);
                assertTrue(remote.routing.contactsSnapshot().isEmpty());
                assertEquals(0, publisher.rpc.pendingRpcCount());
            }
        }
    }

    @Test
    void sourceFailureDoesNotKillWorkerAndLifecycleCannotRestart() throws Exception {
        try (Node publisher = new Node(10, 1, 200)) {
            AtomicBoolean fail = new AtomicBoolean(true);
            ProviderRepublisher job = publisher.job(() -> {
                if (fail.getAndSet(false)) {
                    throw new IllegalStateException("Storage snapshot temporarily unavailable");
                }
                return Set.of(FILE);
            });
            try (job) {
                job.start(() -> true);
                assertThrows(IllegalStateException.class, () -> job.start(() -> true));
                await(() -> !publisher.providers.find(KEY, 20).isEmpty());
            }
            assertThrows(IllegalStateException.class, () -> job.start(() -> true));
        }
    }

    @Test
    void dhtShutdownInterruptsRepublishLookupAndCleansPendingRpc() throws Exception {
        try (Node publisher = new Node(10, 1, 60_000);
             DatagramSocket silent = new DatagramSocket(0, publisher.address)) {
            publisher.routing.observe(new Contact(NodeId.random(), publisher.address, silent.getLocalPort()));
            publisher.keys.add(FILE);
            ProviderRepublisher job = publisher.job(publisher.keys::streamSet);
            try (DhtNode node = new DhtNode(publisher.config, publisher.id, publisher.routing,
                    publisher.rpc, publisher.lookup, job)) {
                node.start();
                await(() -> publisher.rpc.pendingRpcCount() == 1);
                assertTimeoutPreemptively(Duration.ofSeconds(2), node::close);
                assertEquals(0, publisher.rpc.pendingRpcCount());
                assertEquals(DhtNode.State.STOPPING, node.state());
            }
        }
    }

    @Test
    void cleanupRemovesExpiredRecordsWithoutRemovingLiveRecords() throws Exception {
        ProviderStore providers = new ProviderStore(Duration.ofSeconds(5));
        Inet4Address address = (Inet4Address) InetAddress.getByName("127.0.0.1");
        ProviderEntry expired = new ProviderEntry(NodeId.random(), address, 4001);
        ProviderEntry live = new ProviderEntry(NodeId.random(), address, 4001);
        providers.publish(KEY, expired, Duration.ofMillis(10));
        providers.publish(KEY, live);
        Thread.sleep(30);
        providers.cleanupExpired();
        assertEquals(java.util.List.of(live), providers.find(KEY, 20));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Condition not reached");
            Thread.sleep(10);
        }
    }

    private static final class Keys {
        final Set<FileId> values = ConcurrentHashMap.newKeySet();
        void add(FileId key) { values.add(key); }
        void clear() { values.clear(); }
        Set<FileId> streamSet() { return Set.copyOf(values); }
    }

    private static final class Node implements AutoCloseable {
        final NodeId id = NodeId.random();
        final Inet4Address address = (Inet4Address) InetAddress.getByName("127.0.0.1");
        final NodeConfig config;
        final ProviderStore providers;
        final RoutingTable routing = new RoutingTable(id, 20);
        final Keys keys = new Keys();
        final UdpTransport transport;
        final RpcClient rpc;
        final LookupEngine lookup;

        Node(int ttl, int interval, int timeout) throws Exception {
            int port;
            try (DatagramSocket reservation = new DatagramSocket(0, address)) {
                port = reservation.getLocalPort();
            }
            config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port, 4001,
                    "127.0.0.1", 8080, "", 20, ttl, timeout, 0, 256, 3, 30_000,
                    interval, Path.of("target/test-data"));
            providers = new ProviderStore(Duration.ofSeconds(ttl));
            transport = new UdpTransport(config, id, routing, providers);
            rpc = new RpcClient(config, id, transport);
            transport.setResponseHandler(rpc);
            lookup = new LookupEngine(config, id, routing, rpc);
            try {
                transport.start();
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        Contact contact() { return new Contact(id, address, config.udpPort()); }

        ProviderRepublisher job(LocalKeySource source) {
            return new ProviderRepublisher(config, source, providers,
                    new ProviderEntry(id, address, config.tcpPort()), lookup, rpc);
        }

        public void close() {
            routing.close();
            rpc.close();
            transport.close();
        }
    }
}
