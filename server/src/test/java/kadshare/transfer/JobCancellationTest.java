package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class JobCancellationTest {
    private final FileId id = new FileId(FileId.EMPTY_SHA256);

    private Manifest empty() {
        return new Manifest(1, id, 0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
    }

    private JobRegistry.Snapshot stopped(JobRegistry registry, UUID job) {
        return assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            while (true) {
                var snapshot = registry.find(job).orElseThrow();
                if (snapshot.state().terminal()) {
                    return snapshot;
                }
                Thread.sleep(5);
            }
        });
    }

    @Test
    void cannotResumeUntilCleanupEndsAndLateSuccessIsCancelled() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch cleaning = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        try (JobRegistry registry = new JobRegistry((file, progress) -> {
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException exception) {
                    cleaning.countDown();
                    release.await();
                }
            }
            return empty();
        })) {
            UUID first = registry.startDownload(id).jobId();
            assertTrue(entered.await(1, TimeUnit.SECONDS));
            assertEquals(JobRegistry.State.CANCEL_REQUESTED, registry.cancel(first).state());
            assertTrue(cleaning.await(1, TimeUnit.SECONDS));
            assertFalse(registry.find(first).orElseThrow().state().terminal());
            assertThrows(IllegalStateException.class, () -> registry.resume(first));
            assertEquals(JobRegistry.State.CANCEL_REQUESTED, registry.cancel(first).state());
            release.countDown();
            assertEquals(JobRegistry.State.CANCELLED, stopped(registry, first).state());
            UUID next = registry.resume(first).jobId();
            assertNotEquals(first, next);
            assertEquals(JobRegistry.State.COMPLETE, stopped(registry, next).state());
            assertEquals(JobRegistry.State.CANCELLED, registry.find(first).orElseThrow().state());
            assertEquals(2, calls.get());
        }
    }

    @Test
    void failedJobResumesWithFreshCountersAndOldCallbacksCannotChangeNewJob() {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<Consumer<DownloadProgress>> oldObserver = new AtomicReference<>();
        try (JobRegistry registry = new JobRegistry((file, progress) -> {
            if (calls.incrementAndGet() == 1) {
                oldObserver.set(progress);
                throw new IOException("temporary failure");
            }
            return empty();
        })) {
            UUID first = registry.startDownload(id).jobId();
            assertEquals(JobRegistry.State.FAILED, stopped(registry, first).state());
            var resumed = registry.resume(first);
            assertEquals(0, resumed.verifiedBytes());
            assertNull(resumed.error());
            assertNull(resumed.fileSize());
            assertEquals(JobRegistry.State.COMPLETE, stopped(registry, resumed.jobId()).state());
            oldObserver.get().accept(DownloadProgress.phase(DownloadProgress.Phase.LOOKUP));
            assertEquals(JobRegistry.State.FAILED, registry.find(first).orElseThrow().state());
            assertEquals(JobRegistry.State.COMPLETE, registry.find(resumed.jobId()).orElseThrow().state());
        }
    }

    @Test
    void concurrentResumeRequestsCreateOnlyOneNewGeneration() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (JobRegistry registry = new JobRegistry((file, progress) -> {
            if (calls.incrementAndGet() == 1) {
                throw new IOException("first failure");
            }
            return empty();
        }); var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            UUID first = registry.startDownload(id).jobId();
            stopped(registry, first);
            var futures = new ArrayList<java.util.concurrent.Future<JobRegistry.Snapshot>>();
            for (int index = 0; index < 24; index++) {
                futures.add(callers.submit(() -> registry.resume(first)));
            }
            UUID next = futures.getFirst().get(1, TimeUnit.SECONDS).jobId();
            for (var future : futures) {
                assertEquals(next, future.get(1, TimeUnit.SECONDS).jobId());
            }
            stopped(registry, next);
            assertEquals(2, calls.get());
        }
    }

    @Test
    void cancellingOneJobDoesNotInterruptAnotherFile() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        FileId other = new FileId("a".repeat(64));
        try (JobRegistry registry = new JobRegistry((file, progress) -> {
            if (file.equals(other)) {
                entered.countDown();
                new CountDownLatch(1).await();
            }
            return empty();
        })) {
            UUID blocked = registry.startDownload(other).jobId();
            assertTrue(entered.await(1, TimeUnit.SECONDS));
            registry.cancel(blocked);
            assertEquals(JobRegistry.State.COMPLETE,
                    stopped(registry, registry.startDownload(id).jobId()).state());
            assertEquals(JobRegistry.State.CANCELLED, stopped(registry, blocked).state());
        }
    }

    @Test
    void completedJobAndUnknownIdsCannotBeResumed() {
        try (JobRegistry registry = new JobRegistry((file, progress) -> empty())) {
            UUID complete = registry.startDownload(id).jobId();
            stopped(registry, complete);
            assertEquals(JobRegistry.State.COMPLETE, registry.cancel(complete).state());
            assertThrows(IllegalStateException.class, () -> registry.resume(complete));
            assertThrows(NoSuchElementException.class, () -> registry.cancel(UUID.randomUUID()));
            assertThrows(NoSuchElementException.class, () -> registry.resume(UUID.randomUUID()));
            assertThrows(NullPointerException.class, () -> registry.cancel(null));
            assertThrows(NullPointerException.class, () -> registry.resume(null));
        }
    }
}
