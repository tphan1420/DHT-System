package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class JobRegistryTest {
    private final FileId fileId = new FileId(FileId.EMPTY_SHA256);

    private Manifest emptyManifest() {
        return new Manifest(1, fileId, 0, Manifest.CHUNK_SIZE, List.of(), "empty.txt");
    }

    private JobRegistry.Snapshot awaitTerminal(JobRegistry registry, UUID id) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            JobRegistry.Snapshot snapshot = registry.find(id).orElseThrow();
            if (snapshot.state().terminal()) {
                return snapshot;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("Job did not finish");
    }

    @Test
    void startsInBackgroundAndPublishesImmutableResult() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (JobRegistry registry = new JobRegistry((id, progress) -> {
            entered.countDown();
            release.await();
            return emptyManifest();
        })) {
            JobRegistry.Snapshot queued = registry.startDownload(fileId);
            assertEquals(JobRegistry.State.QUEUED, queued.state());
            assertTrue(entered.await(1, TimeUnit.SECONDS));
            assertEquals(JobRegistry.State.CHECKING_LOCAL,
                    registry.find(queued.jobId()).orElseThrow().state());
            assertNull(queued.result());
            release.countDown();
            JobRegistry.Snapshot result = awaitTerminal(registry, queued.jobId());
            assertEquals(JobRegistry.State.COMPLETE, result.state());
            assertEquals(emptyManifest(), result.result());
            assertNull(result.error());
            assertFalse(result.updatedAt().isBefore(result.createdAt()));
            assertEquals(JobRegistry.State.QUEUED, queued.state());
        }
    }

    @Test
    void concurrentRequestsShareOneJobIncludingItsCompletedResult() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        try (JobRegistry registry = new JobRegistry((id, progress) -> {
            calls.incrementAndGet();
            release.await();
            return emptyManifest();
        }); var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var requests = new ArrayList<java.util.concurrent.Future<JobRegistry.Snapshot>>();
            for (int i = 0; i < 32; i++) {
                requests.add(callers.submit(() -> registry.startDownload(fileId)));
            }
            UUID id = requests.getFirst().get(1, TimeUnit.SECONDS).jobId();
            for (var request : requests) {
                assertEquals(id, request.get(1, TimeUnit.SECONDS).jobId());
            }
            release.countDown();
            awaitTerminal(registry, id);
            assertEquals(id, registry.startDownload(fileId).jobId());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void recordsFailureWithoutSilentlyRestartingTheJob() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (JobRegistry registry = new JobRegistry((id, progress) -> {
            calls.incrementAndGet();
            throw new IOException("private local path");
        })) {
            UUID id = registry.startDownload(fileId).jobId();
            JobRegistry.Snapshot failed = awaitTerminal(registry, id);
            assertEquals(JobRegistry.State.FAILED, failed.state());
            assertEquals("IO_ERROR", failed.error().code());
            assertFalse(failed.error().message().contains("private local path"));
            assertNull(failed.result());
            assertEquals(id, registry.startDownload(fileId).jobId());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void anotherFileCanFinishWhileOneDownloadIsBlocked() throws Exception {
        FileId other = new FileId("a".repeat(64));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (JobRegistry registry = new JobRegistry((id, progress) -> {
            if (id.equals(other)) {
                entered.countDown();
                release.await();
                throw new IOException("blocked source");
            }
            return emptyManifest();
        })) {
            registry.startDownload(other);
            assertTrue(entered.await(1, TimeUnit.SECONDS));
            assertEquals(JobRegistry.State.COMPLETE,
                    awaitTerminal(registry, registry.startDownload(fileId).jobId()).state());
            release.countDown();
        }
    }

    @Test
    void closeInterruptsAndWaitsForCleanupBeforeReturning() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch cleaned = new CountDownLatch(1);
        JobRegistry registry = new JobRegistry((id, progress) -> {
            try {
                entered.countDown();
                new CountDownLatch(1).await();
                return emptyManifest();
            } finally {
                cleaned.countDown();
            }
        });
        UUID id = registry.startDownload(fileId).jobId();
        assertTrue(entered.await(1, TimeUnit.SECONDS));
        assertTimeoutPreemptively(Duration.ofSeconds(3), registry::close);
        assertEquals(0, cleaned.getCount());
        assertEquals(JobRegistry.State.CANCELLED, registry.find(id).orElseThrow().state());
        assertThrows(IllegalStateException.class, () -> registry.startDownload(fileId));
        registry.close();
    }

    @Test
    void shutdownCannotPublishLateSuccess() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        JobRegistry registry = new JobRegistry((id, progress) -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException exception) {
            }
            return emptyManifest();
        });
        UUID id = registry.startDownload(fileId).jobId();
        assertTrue(entered.await(1, TimeUnit.SECONDS));
        registry.close();
        assertEquals(JobRegistry.State.CANCELLED, registry.find(id).orElseThrow().state());
        assertNull(registry.find(id).orElseThrow().result());
    }

    @Test
    void allChunkBytesStillNeedVerificationBeforeJobIsComplete() throws Exception {
        CountDownLatch verifying = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FileId id = new FileId("a".repeat(64));
        Manifest manifest = new Manifest(1, id, 100, Manifest.CHUNK_SIZE,
                List.of("b".repeat(64)), "data.bin");
        try (JobRegistry registry = new JobRegistry((file, progress) -> {
            progress.accept(new DownloadProgress(DownloadProgress.Phase.VERIFYING, 100L, 100, 1, 1));
            verifying.countDown();
            release.await();
            return manifest;
        })) {
            UUID job = registry.startDownload(id).jobId();
            assertTrue(verifying.await(1, TimeUnit.SECONDS));
            var snapshot = registry.find(job).orElseThrow();
            assertEquals(100, snapshot.verifiedBytes());
            assertEquals(1, snapshot.chunksDone());
            assertEquals(JobRegistry.State.VERIFYING, snapshot.state());
            assertFalse(snapshot.state().terminal());
            assertNull(snapshot.result());
            release.countDown();
            assertEquals(JobRegistry.State.COMPLETE, awaitTerminal(registry, job).state());
        }
    }

    @Test
    void failurePreservesVerifiedProgressInsteadOfReportingAllBytes() throws Exception {
        try (JobRegistry registry = new JobRegistry((id, progress) -> {
            progress.accept(new DownloadProgress(DownloadProgress.Phase.DOWNLOADING,
                    600_000L, 262_144, 1, 3));
            throw new IOException("peer unavailable");
        })) {
            var result = awaitTerminal(registry, registry.startDownload(fileId).jobId());
            assertEquals(JobRegistry.State.FAILED, result.state());
            assertEquals(600_000L, result.fileSize());
            assertEquals(262_144, result.verifiedBytes());
            assertEquals(1, result.chunksDone());
            assertEquals(3, result.chunksTotal());
            assertNull(result.result());
        }
    }

    @Test
    void immediateCloseLeavesNoQueuedOrRunningJobs() {
        JobRegistry registry = new JobRegistry((id, progress) -> {
            new CountDownLatch(1).await();
            return emptyManifest();
        });
        var ids = new ArrayList<UUID>();
        for (int index = 1; index <= 100; index++) {
            ids.add(registry.startDownload(new FileId("%064x".formatted(index))).jobId());
        }
        registry.close();
        for (UUID id : ids) {
            assertEquals(JobRegistry.State.CANCELLED, registry.find(id).orElseThrow().state());
        }
    }

    @Test
    void rejectsWrongResultAndUnknownIdIsEmpty() throws Exception {
        try (JobRegistry registry = new JobRegistry((id, progress) -> emptyManifest())) {
            assertTrue(registry.find(UUID.randomUUID()).isEmpty());
            assertThrows(NullPointerException.class, () -> registry.startDownload(null));
            assertThrows(NullPointerException.class, () -> registry.find(null));
            JobRegistry.Snapshot failed = awaitTerminal(registry,
                    registry.startDownload(new FileId("b".repeat(64))).jobId());
            assertEquals(JobRegistry.State.FAILED, failed.state());
            assertNull(failed.result());
        }
    }
}
