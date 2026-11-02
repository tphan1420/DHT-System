package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.protocol.tcp.KtpFrameCodec;
import kadshare.protocol.tcp.KtpHeader;
import kadshare.protocol.tcp.KtpRemoteException;
import kadshare.protocol.tcp.TcpServer;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.FileVerifier;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DownloaderTest {
    @Test
    void completesUncommittedLocalDataWithoutAnyPeers() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(source, original);
        destination.manifests().put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            byte[] chunk = source.chunks().readVerified(manifest, index);
            destination.chunks().put(manifest, index, new ByteArrayInputStream(chunk), chunk.length);
        }
        assertFalse(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, destination.downloader().download(List.of(), manifest.fileId()));
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertContents(destination, manifest, original);
    }

    @Test
    void completesUncommittedEmptyFileWithoutContactingOfflinePeer() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        Manifest manifest = prepare(source, new byte[0]);
        destination.manifests().put(manifest);
        InetSocketAddress offline = new InetSocketAddress("127.0.0.1", freePort());
        assertEquals(manifest, destination.downloader().download(offline, manifest.fileId()));
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
    }

    @TempDir Path temporary;

    private record Store(Path root, ManifestStore manifests, ChunkStore chunks,
                         FileCommitService commits, Downloader downloader) {
    }

    private Store store(String name) throws Exception {
        Path root = temporary.resolve(name);
        ManifestStore manifests = new ManifestStore(root);
        ChunkStore chunks = new ChunkStore(root);
        FileCommitService commits = new FileCommitService(manifests, chunks, new FileStateStore(root));
        return new Store(root, manifests, chunks, commits,
                new Downloader(manifests, chunks, commits, new ChunkClient(), new DownloadScheduler(1, 8)));
    }

    private Manifest prepare(Store source, byte[] bytes) throws Exception {
        Path original = Files.createTempFile(temporary, "original-", ".bin");
        Files.write(original, bytes);
        var built = ManifestBuilder.build(original, temporary.resolve("staging-" + original.getFileName()));
        source.manifests().put(built.manifest());
        for (int index = 0; index < built.manifest().chunkCount(); index++) {
            try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                source.chunks().put(built.manifest(), index, input, built.manifest().expectedChunkSize(index));
            }
        }
        source.commits().commit(built.manifest().fileId());
        return built.manifest();
    }

    private TcpServer server(Store store) throws Exception {
        kadshare.config.NodeConfig config = new kadshare.config.NodeConfig(
                kadshare.config.NodeConfig.NodeMode.CREATE, "127.0.0.1", 4000,
                freePort(), "127.0.0.1", 8080, "", 20, 2000, 1, store.root());
        TcpServer server = new TcpServer(config, store.manifests(), store.chunks(), store.commits());
        server.start();
        return server;
    }

    private int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private InetSocketAddress address(TcpServer server) {
        return new InetSocketAddress("127.0.0.1", server.localPort());
    }

    private Path chunkPath(Store store, Manifest manifest, int index) {
        return store.root().resolve("files").resolve(manifest.fileId().hex()).resolve("chunks")
                .resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    private byte[] bytes() {
        byte[] bytes = new byte[600_000];
        new Random(77).nextBytes(bytes);
        return bytes;
    }

    private void assertContents(Store destination, Manifest manifest, byte[] expected) throws Exception {
        ByteArrayOutputStream assembled = new ByteArrayOutputStream();
        for (int index = 0; index < manifest.chunkCount(); index++) {
            assembled.write(destination.chunks().readVerified(manifest, index));
        }
        assertArrayEquals(expected, assembled.toByteArray());
        Path result = Files.createTempFile(temporary, "result-", ".bin");
        Files.write(result, assembled.toByteArray());
        assertEquals(manifest.fileId().hex(), HashUtils.sha256(result));
    }

    @Test
    void progressCountsRecheckedLocalChunkAndOnlySuccessfulNetworkChunks() throws Exception {
        Store source = store("progress-source");
        Store destination = store("progress-target");
        Manifest manifest = prepare(source, bytes());
        destination.manifests().put(manifest);
        byte[] first = source.chunks().readVerified(manifest, 0);
        destination.chunks().put(manifest, 0, new ByteArrayInputStream(first), first.length);
        Files.delete(chunkPath(source, manifest, 0));
        Files.delete(chunkPath(source, manifest, 2));
        var updates = new java.util.concurrent.CopyOnWriteArrayList<DownloadProgress>();
        try (TcpServer server = server(source)) {
            assertThrows(KtpRemoteException.class, () -> destination.downloader().download(
                    List.of(address(server)), manifest.fileId(), updates::add));
        }
        var last = updates.getLast();
        assertEquals(2, last.chunksDone());
        assertEquals(524_288, last.verifiedBytes());
        assertEquals(3, last.chunksTotal());
        assertEquals(600_000L, last.fileSize());
        assertTrue(updates.stream().noneMatch(p -> p.phase() == DownloadProgress.Phase.VERIFYING));
        assertFalse(destination.commits().isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void verifiedCacheAndEmptyFileReportMeasuredTotalsWithoutNetwork() throws Exception {
        Store destination = store("cached-progress");
        Manifest manifest = prepare(destination, bytes());
        var updates = new java.util.ArrayList<DownloadProgress>();
        var unavailable = new InetSocketAddress("127.0.0.1", freePort());
        assertEquals(manifest, destination.downloader().download(
                List.of(unavailable), manifest.fileId(), updates::add));
        assertEquals(600_000, updates.getLast().verifiedBytes());
        assertEquals(3, updates.getLast().chunksDone());
        Manifest empty = prepare(destination, new byte[0]);
        updates.clear();
        destination.downloader().download(List.of(unavailable), empty.fileId(), updates::add);
        assertEquals(0L, updates.getLast().fileSize());
        assertEquals(0, updates.getLast().chunksTotal());
        assertEquals(0, updates.getLast().verifiedBytes());
    }

    @Test
    void downloadsSequentiallyAndCommitsVerifiedLocalFile() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(source, original);
        try (TcpServer server = server(source)) {
            assertEquals(manifest, destination.downloader().download(address(server), manifest.fileId()));
        }
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertContents(destination, manifest, original);
    }

    @Test
    void skipsExistingVerifiedChunkEvenIfPeerNoLongerHasIt() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(source, original);
        destination.manifests().put(manifest);
        byte[] first = source.chunks().readVerified(manifest, 0);
        destination.chunks().put(manifest, 0, new ByteArrayInputStream(first), first.length);
        Files.delete(chunkPath(source, manifest, 0));
        try (TcpServer server = server(source)) {
            destination.downloader().download(address(server), manifest.fileId());
        }
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertContents(destination, manifest, original);
    }

    @Test
    void failedDownloadKeepsProgressAndNextCallResumesMissingChunks() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(source, original);
        byte[] second = source.chunks().readVerified(manifest, 1);
        Files.delete(chunkPath(source, manifest, 1));
        try (TcpServer server = server(source)) {
            assertEquals(StatusCode.NOT_FOUND, assertThrows(KtpRemoteException.class,
                    () -> destination.downloader().download(address(server), manifest.fileId())).status());
            assertFalse(destination.commits().isVerifiedComplete(manifest.fileId()));
            assertArrayEquals(source.chunks().readVerified(manifest, 0),
                    destination.chunks().readVerified(manifest, 0));
            assertThrows(java.nio.file.NoSuchFileException.class,
                    () -> destination.chunks().readVerified(manifest, 1));
            source.chunks().put(manifest, 1, new ByteArrayInputStream(second), second.length);
            source.commits().commit(manifest.fileId());
            Files.delete(chunkPath(source, manifest, 0));
            destination.downloader().download(address(server), manifest.fileId());
        }
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertContents(destination, manifest, original);
    }

    @Test
    void refusesCorruptLocalChunkWithoutDeletingOrReplacingIt() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        Manifest manifest = prepare(source, bytes());
        destination.manifests().put(manifest);
        byte[] corrupt = source.chunks().readVerified(manifest, 0);
        destination.chunks().put(manifest, 0, new ByteArrayInputStream(corrupt), corrupt.length);
        corrupt[0] ^= 1;
        Path path = chunkPath(destination, manifest, 0);
        Files.write(path, corrupt);
        try (TcpServer server = server(source)) {
            assertThrows(ChunkStore.CorruptChunkException.class,
                    () -> destination.downloader().download(address(server), manifest.fileId()));
        }
        assertArrayEquals(corrupt, Files.readAllBytes(path));
        assertFalse(destination.commits().isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void refusesConflictingMetadataAndPreservesLocalManifest() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        Manifest remote = prepare(source, bytes());
        Manifest conflict = new Manifest(1, remote.fileId(), remote.fileSize() + 1,
                remote.chunkSize(), remote.chunkHashes(), "local.bin");
        destination.manifests().put(conflict);
        try (TcpServer server = server(source)) {
            assertThrows(Downloader.MetadataConflictException.class,
                    () -> destination.downloader().download(address(server), remote.fileId()));
        }
        assertEquals(conflict, destination.manifests().get(remote.fileId()));
        assertFalse(destination.commits().isVerifiedComplete(remote.fileId()));
    }

    @Test
    void revalidatesAlreadyCompleteLocalFileWithoutContactingOfflinePeer() throws Exception {
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(destination, original);
        InetSocketAddress offline = new InetSocketAddress("127.0.0.1", freePort());
        assertEquals(manifest, destination.downloader().download(offline, manifest.fileId()));
        assertContents(destination, manifest, original);
        Files.write(chunkPath(destination, manifest, 0), new byte[] {0});
        assertThrows(ChunkStore.CorruptChunkException.class,
                () -> destination.downloader().download(offline, manifest.fileId()));
        assertFalse(destination.commits().isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void restoresMissingChunkFromPreviouslyCompleteLocalFile() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        byte[] original = bytes();
        Manifest manifest = prepare(source, original);
        destination.manifests().put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            byte[] bytes = source.chunks().readVerified(manifest, index);
            destination.chunks().put(manifest, index, new ByteArrayInputStream(bytes), bytes.length);
        }
        destination.commits().commit(manifest.fileId());
        Files.delete(chunkPath(destination, manifest, 1));
        Files.delete(chunkPath(source, manifest, 0));
        try (TcpServer server = server(source)) {
            destination.downloader().download(address(server), manifest.fileId());
        }
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertContents(destination, manifest, original);
    }

    @Test
    void downloadsEmptyFileWithoutChunkFiles() throws Exception {
        Store source = store("source");
        Store destination = store("destination");
        Manifest manifest = prepare(source, new byte[0]);
        try (TcpServer server = server(source)) {
            destination.downloader().download(address(server), manifest.fileId());
        }
        assertTrue(destination.commits().isVerifiedComplete(manifest.fileId()));
        assertFalse(Files.exists(destination.root().resolve("files").resolve(manifest.fileId().hex())
                .resolve("chunks")));
    }

    @Test
    void rejectsConcurrentDownloadOfSameFileAndReleasesGuardAfterFailure() throws Exception {
        Store destination = store("destination");
        FileId id = new FileId("a".repeat(64));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (ServerSocket peer = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            peer.setSoTimeout(3000);
            FutureTask<Void> response = new FutureTask<>(() -> {
                try (Socket socket = peer.accept()) {
                    socket.setSoTimeout(3000);
                    KtpHeader request = KtpFrameCodec.readHeader(socket.getInputStream());
                    assertEquals(32, socket.getInputStream().readNBytes(request.payloadLength()).length);
                    entered.countDown();
                    assertTrue(release.await(3, TimeUnit.SECONDS));
                    KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(0x81,
                            request.requestId(), 1));
                    socket.getOutputStream().write(StatusCode.NOT_FOUND.code());
                    socket.getOutputStream().flush();
                }
                return null;
            });
            Thread responder = Thread.ofVirtual().start(response);
            InetSocketAddress endpoint = new InetSocketAddress(peer.getInetAddress(), peer.getLocalPort());
            FutureTask<Manifest> first = new FutureTask<>(() -> destination.downloader().download(endpoint, id));
            Thread caller = Thread.ofVirtual().start(first);
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertThrows(Downloader.DownloadInProgressException.class,
                        () -> destination.downloader().download(endpoint, id));
            } finally {
                release.countDown();
            }
            ExecutionException failure = assertThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS));
            assertInstanceOf(KtpRemoteException.class, failure.getCause());
            response.get(3, TimeUnit.SECONDS);
            caller.join(3000);
            responder.join(3000);
            assertFalse(caller.isAlive());
            assertFalse(responder.isAlive());
        }
        assertThrows(KtpRemoteException.class, () -> {
            Store source = store("source");
            try (TcpServer server = server(source)) {
                destination.downloader().download(address(server), id);
            }
        });
    }

    @Test
    void validChunkHashesWithWrongWholeFileIdDoNotBecomeComplete() throws Exception {
        Store destination = store("destination");
        byte[] bytes = {1, 2, 3};
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        Manifest bad = new Manifest(1, new FileId("a".repeat(64)), bytes.length,
                Manifest.CHUNK_SIZE, List.of(hash), "bad.bin");
        try (ServerSocket peer = new ServerSocket(0, 2, InetAddress.getLoopbackAddress())) {
            peer.setSoTimeout(3000);
            FutureTask<Void> task = new FutureTask<>(() -> {
                for (int type : new int[] {1, 3}) {
                    try (Socket socket = peer.accept()) {
                        socket.setSoTimeout(3000);
                        KtpHeader request = KtpFrameCodec.readHeader(socket.getInputStream());
                        assertEquals(type, request.type());
                        assertEquals(type == 1 ? 32 : 36,
                                socket.getInputStream().readNBytes(request.payloadLength()).length);
                        byte[] body = type == 1 ? ManifestJsonCodec.encode(bad) : bytes;
                        KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(type | 0x80,
                                request.requestId(), 1 + body.length));
                        socket.getOutputStream().write(0);
                        socket.getOutputStream().write(body);
                        socket.getOutputStream().flush();
                    }
                }
                return null;
            });
            Thread responder = Thread.ofVirtual().start(task);
            InetSocketAddress endpoint = new InetSocketAddress(peer.getInetAddress(), peer.getLocalPort());
            assertThrows(FileVerifier.FileHashMismatchException.class,
                    () -> destination.downloader().download(endpoint, bad.fileId()));
            task.get(3, TimeUnit.SECONDS);
            responder.join(3000);
            assertFalse(responder.isAlive());
        }
        assertFalse(destination.commits().isVerifiedComplete(bad.fileId()));
        assertArrayEquals(bytes, destination.chunks().readVerified(bad, 0));
    }
}
