package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.protocol.tcp.KtpFrameCodec;
import kadshare.protocol.tcp.KtpHeader;
import kadshare.protocol.tcp.KtpRemoteException;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class DownloaderFailoverTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileCommitService commits;
    private Downloader downloader;

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        downloader = new Downloader(manifests, chunks, commits, new ChunkClient(), new DownloadScheduler(1, 8));
    }

    private byte[] content(int length) {
        byte[] bytes = new byte[length];
        new java.util.Random(77).nextBytes(bytes);
        return bytes;
    }

    private String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private Manifest manifest(byte[] bytes) throws Exception {
        List<String> hashes = new ArrayList<>();
        for (int offset = 0; offset < bytes.length; offset += Manifest.CHUNK_SIZE) {
            hashes.add(hash(Arrays.copyOfRange(bytes, offset, Math.min(bytes.length, offset + Manifest.CHUNK_SIZE))));
        }
        return new Manifest(1, new FileId(hash(bytes)), bytes.length, Manifest.CHUNK_SIZE, hashes, "test.bin");
    }

    private enum Mode { GOOD, MISSING, CORRUPT, TRUNCATED }

    private final class Provider implements AutoCloseable {
        private final ServerSocket listener;
        private final Thread worker;
        private final Manifest manifest;
        private final byte[] content;
        private final boolean missingManifest;
        private final Set<Integer> badIndexes;
        private final Mode mode;
        private final Runnable onChunk;
        private final AtomicInteger manifestRequests = new AtomicInteger();
        private final List<Integer> chunkRequests = new CopyOnWriteArrayList<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private volatile boolean closed;

        Provider(Manifest manifest, byte[] content, boolean missingManifest,
                 Set<Integer> badIndexes, Mode mode, Runnable onChunk) throws Exception {
            this.manifest = manifest;
            this.content = content;
            this.missingManifest = missingManifest;
            this.badIndexes = badIndexes;
            this.mode = mode;
            this.onChunk = onChunk;
            listener = new ServerSocket(0, 8, InetAddress.getLoopbackAddress());
            listener.setSoTimeout(100);
            worker = Thread.ofPlatform().daemon(true).start(this::run);
        }

        InetSocketAddress address() {
            return new InetSocketAddress(listener.getInetAddress(), listener.getLocalPort());
        }

        private void run() {
            try {
                while (!closed) {
                    try (Socket socket = listener.accept()) {
                        socket.setSoTimeout(2000);
                        handle(socket);
                    } catch (SocketTimeoutException exception) {
                    } catch (IOException exception) {
                    }
                }
            } catch (Throwable exception) {
                failure.set(exception);
            } finally {
                try {
                    listener.close();
                } catch (IOException exception) {
                    failure.compareAndSet(null, exception);
                }
            }
        }

        private void handle(Socket socket) throws Exception {
            KtpHeader request = KtpFrameCodec.readHeader(socket.getInputStream());
            byte[] body = new byte[request.payloadLength()];
            new DataInputStream(socket.getInputStream()).readFully(body);
            if (request.type() == 1) {
                manifestRequests.incrementAndGet();
                assertEquals(32, body.length);
                reply(socket, request, missingManifest ? StatusCode.NOT_FOUND : StatusCode.OK,
                        missingManifest ? new byte[0] : ManifestJsonCodec.encode(manifest), false);
                return;
            }
            assertEquals(3, request.type());
            assertEquals(36, body.length);
            int index = ByteBuffer.wrap(body).getInt(32);
            chunkRequests.add(index);
            if (onChunk != null) {
                onChunk.run();
            }
            Mode chosen = badIndexes.contains(index) ? mode : Mode.GOOD;
            if (chosen == Mode.MISSING) {
                reply(socket, request, StatusCode.NOT_FOUND, new byte[0], false);
                return;
            }
            int start = index * Manifest.CHUNK_SIZE;
            byte[] bytes = Arrays.copyOfRange(content, start, start + manifest.expectedChunkSize(index));
            if (chosen == Mode.CORRUPT) {
                bytes[0] ^= 1;
            }
            reply(socket, request, StatusCode.OK, bytes, chosen == Mode.TRUNCATED);
        }

        private void reply(Socket socket, KtpHeader request, StatusCode status, byte[] bytes,
                           boolean truncate) throws Exception {
            KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(request.type() | 0x80,
                    request.requestId(), 1 + bytes.length));
            socket.getOutputStream().write(status.code());
            socket.getOutputStream().write(bytes, 0, truncate ? bytes.length - 1 : bytes.length);
            socket.getOutputStream().flush();
        }

        @Override
        public void close() throws Exception {
            closed = true;
            worker.join(3000);
            assertFalse(worker.isAlive());
            assertNull(failure.get(), () -> String.valueOf(failure.get()));
        }
    }

    private Provider provider(Manifest manifest, byte[] bytes, Set<Integer> bad, Mode mode) throws Exception {
        return new Provider(manifest, bytes, false, bad, mode, null);
    }

    @Test
    void triesAnotherPeerWhenManifestIsUnavailable() throws Exception {
        byte[] bytes = content(3);
        Manifest manifest = manifest(bytes);
        try (Provider missing = new Provider(manifest, bytes, true, Set.of(), Mode.GOOD, null);
             Provider good = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            downloader.download(List.of(missing.address(), good.address()), manifest.fileId());
            assertEquals(1, missing.manifestRequests.get());
            assertTrue(missing.chunkRequests.isEmpty());
            assertEquals(List.of(0), good.chunkRequests);
            assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"MISSING", "CORRUPT", "TRUNCATED"})
    void switchesPeerAndExcludesFailedSourceForRestOfDownload(String mode) throws Exception {
        byte[] bytes = content(600_000);
        Manifest manifest = manifest(bytes);
        try (Provider bad = provider(manifest, bytes, Set.of(0), Mode.valueOf(mode));
             Provider good = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            var updates = new CopyOnWriteArrayList<DownloadProgress>();
            downloader.download(List.of(bad.address(), good.address()), manifest.fileId(), updates::add);
            var counted = updates.stream().filter(p -> p.phase() == DownloadProgress.Phase.DOWNLOADING
                    && p.chunksDone() > 0).toList();
            assertEquals(List.of(1, 2, 3), counted.stream().map(DownloadProgress::chunksDone).toList());
            assertEquals(600_000, updates.getLast().verifiedBytes());
            assertEquals(List.of(0), bad.chunkRequests);
            assertEquals(List.of(0, 1, 2), good.chunkRequests);
            assertTrue(commits.isVerifiedComplete(manifest.fileId()));
            assertArrayEquals(Arrays.copyOfRange(bytes, 0, Manifest.CHUNK_SIZE), chunks.readVerified(manifest, 0));
            try (var files = Files.list(temporary.resolve("tmp"))) {
                assertEquals(0, files.count());
            }
        }
    }

    @Test
    void stopsAfterThreeAttemptsEvenIfFourthPeerCouldSucceed() throws Exception {
        byte[] bytes = content(3);
        Manifest manifest = manifest(bytes);
        try (Provider first = provider(manifest, bytes, Set.of(0), Mode.MISSING);
             Provider second = provider(manifest, bytes, Set.of(0), Mode.MISSING);
             Provider third = provider(manifest, bytes, Set.of(0), Mode.MISSING);
             Provider fourth = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            List<InetSocketAddress> peers = List.of(first.address(), second.address(), third.address(), fourth.address());
            assertThrows(KtpRemoteException.class, () -> downloader.download(peers, manifest.fileId()));
            assertEquals(1, first.chunkRequests.size());
            assertEquals(1, second.chunkRequests.size());
            assertEquals(1, third.chunkRequests.size());
            assertTrue(fourth.chunkRequests.isEmpty());
            assertFalse(commits.isVerifiedComplete(manifest.fileId()));
            downloader.download(List.of(fourth.address()), manifest.fileId());
            assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @Test
    void attemptBudgetResetsForEachChunk() throws Exception {
        byte[] bytes = content(Manifest.CHUNK_SIZE + 3);
        Manifest manifest = manifest(bytes);
        try (Provider first = provider(manifest, bytes, Set.of(0), Mode.MISSING);
             Provider second = provider(manifest, bytes, Set.of(), Mode.GOOD);
             Provider third = provider(manifest, bytes, Set.of(1), Mode.MISSING)) {
            downloader.download(List.of(first.address(), second.address(), third.address()), manifest.fileId());
            assertEquals(List.of(0), first.chunkRequests);
            assertEquals(List.of(0, 1), second.chunkRequests);
            assertEquals(List.of(1), third.chunkRequests);
            assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @Test
    void localWriteFailureStopsWithoutTryingAnotherPeer() throws Exception {
        byte[] bytes = content(3);
        Manifest manifest = manifest(bytes);
        Runnable blockLocalStorage = () -> {
            try {
                Files.delete(temporary.resolve("tmp"));
                Files.writeString(temporary.resolve("tmp"), "blocker");
            } catch (IOException exception) {
                throw new RuntimeException(exception);
            }
        };
        try (Provider first = new Provider(manifest, bytes, false, Set.of(), Mode.GOOD, blockLocalStorage);
             Provider second = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            assertThrows(ChunkClient.LocalStorageException.class, () -> downloader.download(
                    List.of(first.address(), second.address()), manifest.fileId()));
            assertEquals(List.of(0), first.chunkRequests);
            assertTrue(second.chunkRequests.isEmpty());
            assertEquals("blocker", Files.readString(temporary.resolve("tmp")));
            assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @Test
    void corruptLocalChunkDoesNotTriggerPeerFailoverOrOverwrite() throws Exception {
        byte[] bytes = content(3);
        Manifest manifest = manifest(bytes);
        manifests.put(manifest);
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        byte[] corrupt = {0, 0, 0};
        Path path = temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks/00000000.chunk");
        Files.write(path, corrupt);
        try (Provider first = provider(manifest, bytes, Set.of(), Mode.GOOD);
             Provider second = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            assertThrows(ChunkStore.CorruptChunkException.class,
                    () -> downloader.download(List.of(first.address(), second.address()), manifest.fileId()));
            assertTrue(first.chunkRequests.isEmpty());
            assertTrue(second.chunkRequests.isEmpty());
            assertArrayEquals(corrupt, Files.readAllBytes(path));
        }
    }

    @Test
    void rejectsEmptySourcesAndIgnoresDuplicateEndpoint() throws Exception {
        byte[] bytes = content(3);
        Manifest manifest = manifest(bytes);
        assertThrows(IllegalArgumentException.class, () -> downloader.download(List.of(), manifest.fileId()));
        try (Provider first = provider(manifest, bytes, Set.of(0), Mode.MISSING);
             Provider second = provider(manifest, bytes, Set.of(), Mode.GOOD)) {
            downloader.download(List.of(first.address(), first.address(), second.address()), manifest.fileId());
            assertEquals(List.of(0), first.chunkRequests);
            assertEquals(List.of(0), second.chunkRequests);
        }
    }
}
