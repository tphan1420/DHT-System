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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class DownloaderParallelTest {
    @TempDir Path temporary;
    private ChunkStore chunks;
    private FileCommitService commits;
    private Downloader downloader;

    @BeforeEach
    void setUp() throws Exception {
        ManifestStore manifests = new ManifestStore(temporary);
        chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        downloader = new Downloader(manifests, chunks, commits, new ChunkClient());
    }

    private String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private final class Peer implements AutoCloseable {
        private final byte[] content = new byte[Manifest.CHUNK_SIZE * 8];
        private final Manifest manifest;
        private final ServerSocket listener;
        private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        private final Thread acceptor;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private final CountDownLatch entered;
        private final CountDownLatch gate;
        private final CountDownLatch stalledClosed = new CountDownLatch(3);
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger maximum = new AtomicInteger();
        private final AtomicInteger totalChunks = new AtomicInteger();
        private final AtomicInteger nodeActive;
        private final AtomicInteger nodeMaximum;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final boolean failFirst;
        private volatile boolean stallAll;
        private final CountDownLatch cancelledSockets = new CountDownLatch(4);
        private volatile boolean closed;

        Peer(int seed, CountDownLatch entered, CountDownLatch gate,
             AtomicInteger nodeActive, AtomicInteger nodeMaximum, boolean failFirst) throws Exception {
            new java.util.Random(seed).nextBytes(content);
            List<String> hashes = new ArrayList<>();
            for (int index = 0; index < 8; index++) {
                hashes.add(hash(Arrays.copyOfRange(content, index * Manifest.CHUNK_SIZE,
                        (index + 1) * Manifest.CHUNK_SIZE)));
            }
            manifest = new Manifest(1, new FileId(hash(content)), content.length,
                    Manifest.CHUNK_SIZE, hashes, "parallel.bin");
            this.entered = entered;
            this.gate = gate;
            this.nodeActive = nodeActive;
            this.nodeMaximum = nodeMaximum;
            this.failFirst = failFirst;
            listener = new ServerSocket(0, 32, InetAddress.getLoopbackAddress());
            listener.setSoTimeout(100);
            acceptor = Thread.ofPlatform().daemon(true).start(this::accept);
        }

        InetSocketAddress address() {
            return new InetSocketAddress(listener.getInetAddress(), listener.getLocalPort());
        }

        private void accept() {
            try {
                while (!closed) {
                    try {
                        Socket socket = listener.accept();
                        sockets.add(socket);
                        workers.submit(() -> handle(socket));
                    } catch (SocketTimeoutException exception) {
                    }
                }
            } catch (Throwable exception) {
                if (!closed) {
                    failure.compareAndSet(null, exception);
                }
            } finally {
                try {
                    listener.close();
                } catch (IOException exception) {
                    failure.compareAndSet(null, exception);
                }
            }
        }

        private void handle(Socket socket) {
            int index = -1;
            boolean counted = false;
            try (socket) {
                socket.setSoTimeout(5000);
                KtpHeader request = KtpFrameCodec.readHeader(socket.getInputStream());
                byte[] body = new byte[request.payloadLength()];
                new DataInputStream(socket.getInputStream()).readFully(body);
                if (request.type() == 1) {
                    byte[] json = ManifestJsonCodec.encode(manifest);
                    KtpFrameCodec.writeHeader(socket.getOutputStream(),
                            new KtpHeader(0x81, request.requestId(), 1 + json.length));
                    socket.getOutputStream().write(0);
                    socket.getOutputStream().write(json);
                    socket.getOutputStream().flush();
                    return;
                }
                assertEquals(3, request.type());
                assertEquals(36, body.length);
                index = ByteBuffer.wrap(body).getInt(32);
                totalChunks.incrementAndGet();
                maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                nodeMaximum.accumulateAndGet(nodeActive.incrementAndGet(), Math::max);
                counted = true;
                if (stallAll) {
                    byte[] bytes = Arrays.copyOfRange(content, index * Manifest.CHUNK_SIZE,
                            (index + 1) * Manifest.CHUNK_SIZE);
                    KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(0x83,
                            request.requestId(), 1 + bytes.length));
                    socket.getOutputStream().write(0);
                    socket.getOutputStream().write(bytes, 0, 1);
                    socket.getOutputStream().flush();
                    entered.countDown();
                    try {
                        assertEquals(-1, socket.getInputStream().read());
                    } finally {
                        cancelledSockets.countDown();
                    }
                    return;
                }
                entered.countDown();
                if (failFirst && index == 0) {
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(0x83, request.requestId(), 1));
                    socket.getOutputStream().write(StatusCode.NOT_FOUND.code());
                    socket.getOutputStream().flush();
                    return;
                }
                assertTrue(gate.await(3, TimeUnit.SECONDS));
                byte[] bytes = Arrays.copyOfRange(content, index * Manifest.CHUNK_SIZE,
                        (index + 1) * Manifest.CHUNK_SIZE);
                KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(0x83,
                        request.requestId(), 1 + bytes.length));
                socket.getOutputStream().write(0);
                if (failFirst) {
                    socket.getOutputStream().write(bytes, 0, 1);
                    socket.getOutputStream().flush();
                    assertEquals(-1, socket.getInputStream().read());
                } else {
                    socket.getOutputStream().write(bytes);
                    socket.getOutputStream().flush();
                }
            } catch (IOException exception) {
            } catch (Throwable exception) {
                if (!closed) {
                    failure.compareAndSet(null, exception);
                }
            } finally {
                if (counted) {
                    active.decrementAndGet();
                    nodeActive.decrementAndGet();
                    if (failFirst && index != 0) {
                        stalledClosed.countDown();
                    }
                }
                sockets.remove(socket);
            }
        }

        @Override
        public void close() throws Exception {
            gate.countDown();
            closed = true;
            acceptor.join(2000);
            for (Socket socket : sockets) {
                socket.close();
            }
            workers.shutdownNow();
            workers.close();
            assertFalse(acceptor.isAlive());
            assertNull(failure.get(), () -> String.valueOf(failure.get()));
        }
    }

    @Test
    void registryCancelClosesTcpWorkersAndResumeKeepsVerifiedLocalChunk() throws Exception {
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch gate = new CountDownLatch(0);
        try (Peer peer = new Peer(99, entered, gate, new AtomicInteger(), new AtomicInteger(), false)) {
            peer.stallAll = true;
            new ManifestStore(temporary).put(peer.manifest);
            byte[] first = Arrays.copyOfRange(peer.content, 0, Manifest.CHUNK_SIZE);
            chunks.put(peer.manifest, 0, new java.io.ByteArrayInputStream(first), first.length);
            try (JobRegistry registry = new JobRegistry((id, progress) ->
                    downloader.download(List.of(peer.address()), id, progress))) {
                var started = registry.startDownload(peer.manifest.fileId());
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertEquals(1, registry.find(started.jobId()).orElseThrow().chunksDone());
                registry.cancel(started.jobId());
                var cancelled = assertTimeoutPreemptively(java.time.Duration.ofSeconds(3), () -> {
                    while (true) {
                        var snapshot = registry.find(started.jobId()).orElseThrow();
                        if (snapshot.state().terminal()) {
                            return snapshot;
                        }
                        Thread.sleep(5);
                    }
                });
                assertEquals(JobRegistry.State.CANCELLED, cancelled.state());
                assertTrue(peer.cancelledSockets.await(3, TimeUnit.SECONDS));
                assertArrayEquals(first, chunks.readVerified(peer.manifest, 0));
                assertFalse(commits.isVerifiedComplete(peer.manifest.fileId()));
                try (var files = Files.list(temporary.resolve("tmp"))) {
                    assertEquals(0, files.count());
                }
                peer.stallAll = false;
                var resumed = registry.resume(started.jobId());
                assertNotEquals(started.jobId(), resumed.jobId());
                var complete = assertTimeoutPreemptively(java.time.Duration.ofSeconds(5), () -> {
                    while (true) {
                        var snapshot = registry.find(resumed.jobId()).orElseThrow();
                        if (snapshot.state().terminal()) {
                            return snapshot;
                        }
                        Thread.sleep(5);
                    }
                });
                assertEquals(JobRegistry.State.COMPLETE, complete.state());
                assertEquals(peer.content.length, complete.verifiedBytes());
                assertEquals(11, peer.totalChunks.get());
                assertTrue(commits.isVerifiedComplete(peer.manifest.fileId()));
                assertArrayEquals(first, chunks.readVerified(peer.manifest, 0));
            }
        }
    }

    @Test
    void downloadsAtMostFourChunksOfOneFileAtOnce() throws Exception {
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch release = new CountDownLatch(1);
        try (Peer peer = new Peer(1, entered, release, new AtomicInteger(), new AtomicInteger(), false)) {
            FutureTask<Manifest> task = new FutureTask<>(() -> downloader.download(peer.address(), peer.manifest.fileId()));
            Thread caller = Thread.ofVirtual().start(task);
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertEquals(4, peer.active.get());
            } finally {
                release.countDown();
            }
            assertEquals(peer.manifest, task.get(5, TimeUnit.SECONDS));
            caller.join(3000);
            assertEquals(4, peer.maximum.get());
            assertEquals(8, peer.totalChunks.get());
            assertTrue(commits.isVerifiedComplete(peer.manifest.fileId()));
            for (int index = 0; index < peer.manifest.chunkCount(); index++) {
                assertArrayEquals(Arrays.copyOfRange(peer.content, index * Manifest.CHUNK_SIZE,
                        (index + 1) * Manifest.CHUNK_SIZE), chunks.readVerified(peer.manifest, index));
            }
        }
    }

    @Test
    void threeConcurrentFilesShareEightNodeTransfers() throws Exception {
        CountDownLatch entered = new CountDownLatch(8);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger nodeActive = new AtomicInteger();
        AtomicInteger nodeMaximum = new AtomicInteger();
        try (Peer first = new Peer(1, entered, release, nodeActive, nodeMaximum, false);
             Peer second = new Peer(2, entered, release, nodeActive, nodeMaximum, false);
             Peer third = new Peer(3, entered, release, nodeActive, nodeMaximum, false);
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Peer> peers = List.of(first, second, third);
            List<Future<Manifest>> results = new ArrayList<>();
            for (Peer peer : peers) {
                results.add(callers.submit(() -> downloader.download(peer.address(), peer.manifest.fileId())));
            }
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                assertEquals(8, nodeActive.get());
            } finally {
                release.countDown();
            }
            for (int index = 0; index < peers.size(); index++) {
                Peer peer = peers.get(index);
                assertEquals(peer.manifest, results.get(index).get(5, TimeUnit.SECONDS));
                assertTrue(peer.maximum.get() <= 4);
                assertEquals(8, peer.totalChunks.get());
                assertTrue(commits.isVerifiedComplete(peer.manifest.fileId()));
            }
            assertEquals(8, nodeMaximum.get());
        }
    }

    @Test
    void firstFailureClosesStalledTcpWorkersAndAllowsCleanRetry() throws Exception {
        CountDownLatch entered = new CountDownLatch(4);
        try (Peer broken = new Peer(1, entered, new CountDownLatch(0), new AtomicInteger(), new AtomicInteger(), true)) {
            assertThrows(KtpRemoteException.class,
                    () -> downloader.download(broken.address(), broken.manifest.fileId()));
            assertTrue(broken.stalledClosed.await(3, TimeUnit.SECONDS));
            assertEquals(4, broken.totalChunks.get());
            assertFalse(commits.isVerifiedComplete(broken.manifest.fileId()));
            try (var files = Files.list(temporary.resolve("tmp"))) {
                assertEquals(0, files.count());
            }
            try (Peer good = new Peer(1, new CountDownLatch(0), new CountDownLatch(0),
                    new AtomicInteger(), new AtomicInteger(), false)) {
                assertEquals(good.manifest,
                        downloader.download(good.address(), good.manifest.fileId()));
                assertTrue(commits.isVerifiedComplete(good.manifest.fileId()));
            }
        }
    }
}
