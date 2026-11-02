package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class JobRecoveryTest {
    @TempDir Path root;

    private record Storage(ManifestStore manifests, ChunkStore chunks, FileCommitService commits,
                           DownloadJobStore jobs) { }

    private Storage storage() throws Exception {
        var manifests = new ManifestStore(root);
        var chunks = new ChunkStore(root);
        return new Storage(manifests, chunks,
                new FileCommitService(manifests, chunks, new FileStateStore(root)), new DownloadJobStore(root));
    }

    private DownloadJobStore.Entry intent(FileId file, long generation, DownloadJobStore.Outcome outcome) {
        return new DownloadJobStore.Entry(UUID.randomUUID(), file, generation, Instant.now(), outcome);
    }

    private ManifestBuilder.BuildResult partial(Storage storage, int chunkCount) throws Exception {
        byte[] bytes = new byte[600_000];
        new java.util.Random(12).nextBytes(bytes);
        Path original = Files.write(root.resolve("source.bin"), bytes);
        var built = ManifestBuilder.build(original, root.resolve("staging"));
        storage.manifests().put(built.manifest());
        for (int index = 0; index < chunkCount; index++) {
            try (var input = Files.newInputStream(built.chunks().get(index))) {
                storage.chunks().put(built.manifest(), index, input, built.manifest().expectedChunkSize(index));
            }
        }
        return built;
    }

    private void recover(Storage storage, JobRegistry registry) throws Exception {
        new FileRecovery(root, storage.commits()).recover();
        registry.recover(storage.manifests(), storage.chunks(), storage.commits());
    }

    private JobRegistry.Snapshot terminal(JobRegistry registry, UUID id) {
        return assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            while (true) {
                var snapshot = registry.find(id).orElseThrow();
                if (snapshot.state().terminal()) return snapshot;
                Thread.sleep(5);
            }
        });
    }

    @Test
    void pendingPartialJobKeepsUuidWaitsAndOnlyResumesAfterExplicitRequest() throws Exception {
        Storage initial = storage();
        var built = partial(initial, 1);
        var entry = intent(built.manifest().fileId(), 1, DownloadJobStore.Outcome.PENDING);
        initial.jobs().create(entry);
        Storage reopened = storage();
        AtomicInteger calls = new AtomicInteger();
        try (var registry = new JobRegistry((id, progress) -> {
            calls.incrementAndGet();
            for (int index = 1; index < built.manifest().chunkCount(); index++) {
                try (var input = Files.newInputStream(built.chunks().get(index))) {
                    reopened.chunks().put(built.manifest(), index, input, built.manifest().expectedChunkSize(index));
                }
            }
            return reopened.commits().commit(id);
        }, reopened.jobs())) {
            recover(reopened, registry);
            var waiting = registry.find(entry.jobId()).orElseThrow();
            assertEquals(JobRegistry.State.WAITING_USER, waiting.state());
            assertEquals(262_144, waiting.verifiedBytes());
            assertEquals(1, waiting.chunksDone());
            assertEquals(3, waiting.chunksTotal());
            assertEquals(0, calls.get());
            assertEquals(entry.jobId(), registry.startDownload(entry.fileId()).jobId());
            assertEquals(0, calls.get());
            var resumed = registry.resume(entry.jobId());
            assertNotEquals(entry.jobId(), resumed.jobId());
            assertEquals(JobRegistry.State.COMPLETE, terminal(registry, resumed.jobId()).state());
            assertEquals(1, calls.get());
            assertEquals(2, reopened.jobs().load().entries().size());
            assertTrue(reopened.commits().isVerifiedComplete(entry.fileId()));
        }
    }

    @Test
    void previouslyAcceptedJobWithoutManifestReturnsWaitingWithUnknownTotals() throws Exception {
        Storage storage = storage();
        var entry = intent(new FileId("a".repeat(64)), 1, DownloadJobStore.Outcome.FAILED);
        storage.jobs().create(entry);
        AtomicInteger calls = new AtomicInteger();
        try (var registry = new JobRegistry((id, progress) -> { calls.incrementAndGet(); throw new IOException(); }, storage.jobs())) {
            recover(storage, registry);
            var snapshot = registry.find(entry.jobId()).orElseThrow();
            assertEquals(JobRegistry.State.WAITING_USER, snapshot.state());
            assertNull(snapshot.fileSize());
            assertEquals(0, snapshot.verifiedBytes());
            assertEquals(0, calls.get());
        }
    }

    @Test
    void completeDataIsRevalidatedBeforeRecoveringCompleteDespitePendingMetadata() throws Exception {
        Storage storage = storage();
        var built = partial(storage, 3);
        var entry = intent(built.manifest().fileId(), 1, DownloadJobStore.Outcome.PENDING);
        storage.jobs().create(entry);
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError("No network allowed"); }, storage.jobs())) {
            recover(storage, registry);
            var snapshot = registry.find(entry.jobId()).orElseThrow();
            assertEquals(JobRegistry.State.COMPLETE, snapshot.state());
            assertEquals(600_000, snapshot.verifiedBytes());
            assertEquals(built.manifest(), snapshot.result());
        }
    }

    @Test
    void corruptionAfterPreviousCompleteBlocksOrdinaryResume() throws Exception {
        Storage storage = storage();
        var built = partial(storage, 3);
        var entry = intent(built.manifest().fileId(), 1, DownloadJobStore.Outcome.COMPLETE);
        storage.jobs().create(entry);
        Path chunk = root.resolve("files").resolve(entry.fileId().hex()).resolve("chunks/00000000.chunk");
        Files.write(chunk, new byte[Manifest.CHUNK_SIZE]);
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, storage.jobs())) {
            recover(storage, registry);
            assertEquals(JobRegistry.State.INTEGRITY_FAILED, registry.find(entry.jobId()).orElseThrow().state());
            assertThrows(IllegalStateException.class, () -> registry.resume(entry.jobId()));
            assertEquals(Manifest.CHUNK_SIZE, Files.size(chunk));
        }
    }

    @Test
    void wholeFileMismatchDoesNotBecomeAnOrdinaryIncompleteDownload() throws Exception {
        Storage storage = storage();
        byte[] bytes = {1, 2, 3};
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        Manifest manifest = new Manifest(1, new FileId("a".repeat(64)), 3,
                Manifest.CHUNK_SIZE, List.of(hash), "wrong-id.bin");
        storage.manifests().put(manifest);
        storage.chunks().put(manifest, 0, new java.io.ByteArrayInputStream(bytes), 3);
        var entry = intent(manifest.fileId(), 1, DownloadJobStore.Outcome.PENDING);
        storage.jobs().create(entry);
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, storage.jobs())) {
            recover(storage, registry);
            var snapshot = registry.find(entry.jobId()).orElseThrow();
            assertEquals(JobRegistry.State.INTEGRITY_FAILED, snapshot.state());
            assertEquals(3, snapshot.verifiedBytes());
            assertThrows(IllegalStateException.class, () -> registry.resume(entry.jobId()));
        }
    }

    @Test
    void malformedManifestAndPersistedBlockedOutcomeCannotResume() throws Exception {
        Storage storage = storage();
        var built = partial(storage, 1);
        var blocked = intent(built.manifest().fileId(), 1, DownloadJobStore.Outcome.INVALID_MANIFEST);
        storage.jobs().create(blocked);
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, storage.jobs())) {
            recover(storage, registry);
            assertEquals(JobRegistry.State.INVALID_MANIFEST, registry.find(blocked.jobId()).orElseThrow().state());
            assertThrows(IllegalStateException.class, () -> registry.resume(blocked.jobId()));
        }
        Files.writeString(root.resolve("files").resolve(blocked.fileId().hex()).resolve("manifest.json"), "{}");
        Storage reopened = storage();
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, reopened.jobs())) {
            recover(reopened, registry);
            assertEquals(JobRegistry.State.INVALID_MANIFEST, registry.find(blocked.jobId()).orElseThrow().state());
        }
    }

    @Test
    void generationWinsOverClockOrderAndOldJobResumeReturnsLatest() throws Exception {
        Storage storage = storage();
        FileId id = new FileId("a".repeat(64));
        var first = new DownloadJobStore.Entry(UUID.randomUUID(), id, 1,
                Instant.parse("2026-11-02T00:00:00Z"), DownloadJobStore.Outcome.FAILED);
        var second = new DownloadJobStore.Entry(UUID.randomUUID(), id, 2,
                Instant.parse("2020-01-01T00:00:00Z"), DownloadJobStore.Outcome.CANCELLED);
        storage.jobs().create(first);
        storage.jobs().create(second);
        AtomicInteger calls = new AtomicInteger();
        try (var registry = new JobRegistry((file, progress) -> { calls.incrementAndGet(); throw new IOException(); }, storage.jobs())) {
            recover(storage, registry);
            assertEquals("PREVIOUS_FAILURE", registry.find(first.jobId()).orElseThrow().error().code());
            assertEquals(second.jobId(), registry.resume(first.jobId()).jobId());
            assertEquals(0, calls.get());
            UUID next = registry.resume(second.jobId()).jobId();
            assertEquals(JobRegistry.State.FAILED, terminal(registry, next).state());
            assertEquals(1, calls.get());
            assertTrue(storage.jobs().load().entries().stream().anyMatch(entry -> entry.jobId().equals(next) && entry.generation() == 3));
        }
    }

    @Test
    void admissionFailureDoesNotStartWorkersOrPoisonTheFileReservation() throws Exception {
        Storage storage = storage();
        Path directory = root.resolve("jobs/downloads");
        AtomicInteger calls = new AtomicInteger();
        FileId id = new FileId(FileId.EMPTY_SHA256);
        Manifest empty = new Manifest(1, id, 0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        try (var registry = new JobRegistry((file, progress) -> { calls.incrementAndGet(); return empty; }, storage.jobs())) {
            recover(storage, registry);
            Files.delete(directory);
            Files.writeString(directory, "blocker");
            assertThrows(UncheckedIOException.class, () -> registry.startDownload(id));
            assertEquals(0, calls.get());
            Files.delete(directory);
            Files.createDirectory(directory);
            UUID next = registry.startDownload(id).jobId();
            assertEquals(JobRegistry.State.COMPLETE, terminal(registry, next).state());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void persistentRegistryMustRecoverBeforeAcceptingNewWork() throws Exception {
        Storage storage = storage();
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, storage.jobs())) {
            assertThrows(IllegalStateException.class, () -> registry.startDownload(new FileId("a".repeat(64))));
            recover(storage, registry);
            assertThrows(IllegalStateException.class,
                    () -> registry.recover(storage.manifests(), storage.chunks(), storage.commits()));
        }
    }

    @Test
    void unrelatedPartialStorageDoesNotInventDownloadJobsForUploadData() throws Exception {
        Storage storage = storage();
        partial(storage, 1);
        try (var registry = new JobRegistry((id, progress) -> { throw new AssertionError(); }, storage.jobs())) {
            new FileRecovery(root, storage.commits()).recover();
            assertEquals(0, registry.recover(storage.manifests(), storage.chunks(), storage.commits()).restoredJobs());
        }
    }
}
