package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class FileCommitServiceTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileStateStore states;
    private FileCommitService commits;

    @Test
    void verifiedKeySnapshotIsImmutableAndTracksCommitFailureAndInvalidation() throws Exception {
        Manifest manifest = prepare(new byte[] {1, 2, 3});
        assertTrue(commits.verifiedCompleteKeys().isEmpty());
        commits.commit(manifest.fileId());
        var snapshot = commits.verifiedCompleteKeys();
        assertEquals(java.util.Set.of(manifest.fileId()), snapshot);
        assertThrows(UnsupportedOperationException.class, snapshot::clear);

        Files.delete(temporary.resolve("data/files").resolve(manifest.fileId().hex())
                .resolve("chunks/00000000.chunk"));
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertTrue(commits.verifiedCompleteKeys().isEmpty());
        assertEquals(java.util.Set.of(manifest.fileId()), snapshot);

        Manifest other = prepare(new byte[] {4, 5, 6});
        commits.commit(other.fileId());
        commits.invalidate(other.fileId());
        assertTrue(commits.verifiedCompleteKeys().isEmpty());
    }

    @BeforeEach
    void setUp() throws IOException {
        Path data = temporary.resolve("data");
        manifests = new ManifestStore(data);
        chunks = new ChunkStore(data);
        states = new FileStateStore(data);
        commits = new FileCommitService(manifests, chunks, states);
    }

    private String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private Manifest singleChunk(byte[] bytes, FileId id, String name) throws Exception {
        return new Manifest(1, id, bytes.length, Manifest.CHUNK_SIZE,
                List.of(hash(bytes)), name);
    }

    private Manifest prepare(byte[] bytes) throws Exception {
        Path source = Files.createTempFile(temporary, "source-", ".bin");
        Files.write(source, bytes);
        var built = ManifestBuilder.build(source,
                temporary.resolve("prepared-" + source.getFileName()));
        Manifest manifest = built.manifest();
        manifests.put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            try (var input = Files.newInputStream(built.chunks().get(index))) {
                chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        return manifest;
    }

    private Path chunkPath(Manifest manifest, int index) {
        return temporary.resolve("data/files").resolve(manifest.fileId().hex())
                .resolve("chunks").resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 262144, 262145, 600000})
    void marksOnlySuccessfullyVerifiedFileAsComplete(int size) throws Exception {
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        Manifest manifest = prepare(bytes);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, commits.commit(manifest.fileId()));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, commits.commit(manifest.fileId()));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void missingManifestNeverBecomesCompleteAndDoesNotLeaveCommitBusy() throws Exception {
        byte[] bytes = {1, 2, 3};
        FileId id = new FileId(hash(bytes));
        assertThrows(NoSuchFileException.class, () -> commits.commit(id));
        assertFalse(commits.isVerifiedComplete(id));
        Manifest manifest = prepare(bytes);
        assertEquals(manifest, commits.commit(id));
        assertTrue(commits.isVerifiedComplete(id));
    }

    @Test
    void missingChunkCanBeAddedAndCommittedAgain() throws Exception {
        byte[] bytes = {4, 5, 6};
        Manifest manifest = singleChunk(bytes, new FileId(hash(bytes)), "file.bin");
        manifests.put(manifest);
        assertThrows(NoSuchFileException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, manifests.get(manifest.fileId()));
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        assertEquals(manifest, commits.commit(manifest.fileId()));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void wrongWholeFileHashNeverBecomesCompleteAndKeepsData() throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = singleChunk(bytes, new FileId("0".repeat(64)), "wrong.bin");
        manifests.put(manifest);
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, manifests.get(manifest.fileId()));
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
    }

    @Test
    void repeatedCommitRechecksDiskAndRevokesReadinessOnCorruption() throws Exception {
        byte[] bytes = {7, 8, 9};
        Manifest manifest = prepare(bytes);
        commits.commit(manifest.fileId());
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        Files.write(chunkPath(manifest, 0), new byte[] {7, 0, 9});
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertTrue(Files.exists(chunkPath(manifest, 0)));
    }

    @Test
    void emptyFileStillRequiresExplicitCommit() throws Exception {
        Manifest manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0,
                Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        manifests.put(manifest);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, commits.commit(manifest.fileId()));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        assertFalse(Files.exists(chunkPath(manifest, 0)));
    }

    @Test
    void newServiceDoesNotInheritReadinessFromPreviousInstance() throws Exception {
        Manifest manifest = prepare(new byte[] {1, 3, 5});
        commits.commit(manifest.fileId());
        FileCommitService reopened = new FileCommitService(
                new ManifestStore(temporary.resolve("data")),
                new ChunkStore(temporary.resolve("data")),
                new FileStateStore(temporary.resolve("data")));
        assertFalse(reopened.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, reopened.commit(manifest.fileId()));
        assertTrue(reopened.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void returnsStoredNameInsteadOfRenamingFromDuplicateMetadata() throws Exception {
        byte[] bytes = {2, 4, 6};
        FileId id = new FileId(hash(bytes));
        Manifest original = singleChunk(bytes, id, "original.bin");
        Manifest renamed = singleChunk(bytes, id, "renamed.bin");
        manifests.put(original);
        assertEquals(ManifestStore.PutResult.ALREADY_PRESENT, manifests.put(renamed));
        chunks.put(original, 0, new ByteArrayInputStream(bytes), bytes.length);
        assertEquals("original.bin", commits.commit(id).fileName());
    }

    @Test
    void concurrentSameFileCommitsCompleteOrReportBusyWithoutLosingReadiness() throws Exception {
        byte[] bytes = new byte[600000];
        new Random(11).nextBytes(bytes);
        Manifest manifest = prepare(bytes);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<Boolean>> tasks = new ArrayList<>();
        for (int index = 0; index < 16; index++) {
            tasks.add(() -> {
                start.await();
                try {
                    assertEquals(manifest, commits.commit(manifest.fileId()));
                    return true;
                } catch (FileCommitService.CommitInProgressException exception) {
                    return false;
                }
            });
        }
        int successful = 0;
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (var task : tasks) futures.add(workers.submit(task));
            start.countDown();
            for (var future : futures) if (future.get()) successful++;
        }
        assertTrue(successful >= 1);
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        assertEquals(manifest, commits.commit(manifest.fileId()));
    }

    @Test
    void concurrentDifferentFileCommitsKeepIndependentReadiness() throws Exception {
        List<Manifest> files = new ArrayList<>();
        List<Callable<Manifest>> tasks = new ArrayList<>();
        for (int index = 0; index < 8; index++) {
            Manifest manifest = prepare(new byte[] {(byte) index, 2, 3});
            files.add(manifest);
            tasks.add(() -> commits.commit(manifest.fileId()));
        }
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = workers.invokeAll(tasks);
            for (int index = 0; index < files.size(); index++) {
                assertEquals(files.get(index), futures.get(index).get());
                assertTrue(commits.isVerifiedComplete(files.get(index).fileId()));
            }
        }
    }

    private Path statePath(FileId fileId) {
        return temporary.resolve("data/files").resolve(fileId.hex()).resolve("state.json");
    }

    @Test
    void commitPersistsSnapshotAndFailedRecheckReplacesItWithIncomplete() throws Exception {
        byte[] bytes = {3, 4, 5};
        Manifest manifest = prepare(bytes);
        commits.commit(manifest.fileId());
        assertTrue(Files.readString(statePath(manifest.fileId()))
                .contains("\"state\":\"VERIFIED_COMPLETE\""));
        Files.write(chunkPath(manifest, 0), new byte[] {3, 0, 5});
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertTrue(Files.readString(statePath(manifest.fileId()))
                .contains("\"state\":\"INCOMPLETE\""));
    }

    @Test
    void savedCompleteHintCannotMakeMissingChunksReady() throws Exception {
        byte[] bytes = {4, 8, 12};
        Manifest manifest = singleChunk(bytes, new FileId(hash(bytes)), "missing.bin");
        manifests.put(manifest);
        states.write(manifest.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertThrows(NoSuchFileException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertTrue(Files.readString(statePath(manifest.fileId()))
                .contains("\"state\":\"INCOMPLETE\""));
    }

    @Test
    void failedStateWriteDoesNotGrantReadinessOrLeaveCommitBusy() throws Exception {
        byte[] bytes = {5, 10, 15};
        Manifest manifest = prepare(bytes);
        Path blocked = Files.createDirectory(statePath(manifest.fileId()));
        Path blocker = Files.writeString(blocked.resolve("keep.txt"), "keep");
        assertThrows(IOException.class, () -> commits.commit(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
        assertEquals("keep", Files.readString(blocker));
        Files.delete(blocker);
        Files.delete(blocked);
        assertEquals(manifest, commits.commit(manifest.fileId()));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
    }

}
