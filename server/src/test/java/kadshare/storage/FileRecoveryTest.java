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
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class FileRecoveryTest {
    @TempDir Path temporary;
    private Path data;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileStateStore states;
    private FileCommitService commits;

    @BeforeEach
    void setUp() throws IOException {
        data = temporary.resolve("data");
        manifests = new ManifestStore(data);
        chunks = new ChunkStore(data);
        states = new FileStateStore(data);
        commits = new FileCommitService(manifests, chunks, states);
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

    private Path directory(FileId id) {
        return data.resolve("files").resolve(id.hex());
    }

    private FileRecovery.Report recover() throws IOException {
        return new FileRecovery(data, commits).recover();
    }

    @Test
    void emptyStorageProducesEmptyReport() throws Exception {
        FileRecovery.Report report = recover();
        assertTrue(report.verifiedFiles().isEmpty());
        assertTrue(report.failedFiles().isEmpty());
        assertTrue(report.ignoredEntries().isEmpty());
        assertFalse(Files.exists(data.resolve("files")));
    }

    @Test
    void restoresCompleteFilesIncludingEmptyAndKeepsPartialDataAndOrphanTemp() throws Exception {
        byte[] bytes = new byte[600000];
        new Random(42).nextBytes(bytes);
        Manifest complete = prepare(bytes);
        Manifest empty = prepare(new byte[0]);
        Manifest partial = prepare(new byte[] {1, 2, 3});
        Files.delete(directory(partial.fileId()).resolve("chunks/00000000.chunk"));
        states.write(partial.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
        Path orphan = Files.writeString(data.resolve("tmp/orphan.part"), "keep");
        FileRecovery.Report report = recover();
        assertEquals(Set.of(complete.fileId(), empty.fileId()), Set.copyOf(report.verifiedFiles()));
        assertEquals(1, report.failedFiles().size());
        assertEquals(partial.fileId(), report.failedFiles().get(0).fileId());
        assertInstanceOf(NoSuchFileException.class, report.failedFiles().get(0).cause());
        assertTrue(commits.isVerifiedComplete(complete.fileId()));
        assertTrue(commits.isVerifiedComplete(empty.fileId()));
        assertFalse(commits.isVerifiedComplete(partial.fileId()));
        assertEquals(partial, manifests.get(partial.fileId()));
        assertEquals("keep", Files.readString(orphan));
        assertFalse(Files.exists(directory(partial.fileId()).resolve("chunks/00000000.chunk")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "malformed", "incomplete", "complete"})
    void revalidatesContentsIndependentlyOfStateHint(String hint) throws Exception {
        Manifest manifest = prepare(new byte[] {3, 6, 9});
        Path state = directory(manifest.fileId()).resolve("state.json");
        switch (hint) {
            case "malformed" -> Files.writeString(state, "not JSON");
            case "incomplete" -> states.write(manifest.fileId(), FileStateStore.State.INCOMPLETE);
            case "complete" -> states.write(manifest.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
            case "missing" -> assertFalse(Files.exists(state));
            default -> throw new AssertionError(hint);
        }
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        FileRecovery.Report report = recover();
        assertEquals(List.of(manifest.fileId()), report.verifiedFiles());
        assertTrue(report.failedFiles().isEmpty());
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        assertTrue(Files.readString(state).contains("\"state\":\"VERIFIED_COMPLETE\""));
    }

    @Test
    void invalidManifestIsReportedWithoutBlockingValidFilesOrDeletingData() throws Exception {
        Manifest good = prepare(new byte[] {4, 5, 6});
        FileId invalid = new FileId("a".repeat(64));
        Path badDirectory = Files.createDirectories(directory(invalid));
        Path badManifest = Files.writeString(badDirectory.resolve("manifest.json"), "{bad");
        FileRecovery.Report report = recover();
        assertEquals(List.of(good.fileId()), report.verifiedFiles());
        assertEquals(1, report.failedFiles().size());
        assertEquals(invalid, report.failedFiles().get(0).fileId());
        assertFalse(commits.isVerifiedComplete(invalid));
        assertTrue(commits.isVerifiedComplete(good.fileId()));
        assertEquals("{bad", Files.readString(badManifest));
    }

    @Test
    void wrongWholeFileIdIsReportedEvenWhenChunkHashMatches() throws Exception {
        byte[] bytes = {1, 2, 3};
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        FileId id = new FileId("0".repeat(64));
        Manifest manifest = new Manifest(1, id, 3, Manifest.CHUNK_SIZE, List.of(hash), "wrong.bin");
        manifests.put(manifest);
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        FileRecovery.Report report = recover();
        assertTrue(report.verifiedFiles().isEmpty());
        assertEquals(id, report.failedFiles().get(0).fileId());
        assertFalse(commits.isVerifiedComplete(id));
        assertEquals(manifest, manifests.get(id));
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
    }

    @Test
    void corruptChunkWithOldCompleteHintNeverBecomesReady() throws Exception {
        Manifest manifest = prepare(new byte[] {7, 8, 9});
        states.write(manifest.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
        Path chunk = directory(manifest.fileId()).resolve("chunks/00000000.chunk");
        byte[] corrupt = {7, 0, 9};
        Files.write(chunk, corrupt);
        FileRecovery.Report report = recover();
        assertTrue(report.verifiedFiles().isEmpty());
        assertEquals(manifest.fileId(), report.failedFiles().get(0).fileId());
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertArrayEquals(corrupt, Files.readAllBytes(chunk));
        assertTrue(Files.readString(directory(manifest.fileId()).resolve("state.json"))
                .contains("\"state\":\"INCOMPLETE\""));
    }

    @Test
    void missingManifestIsReportedWhileOtherFilesAreRecovered() throws Exception {
        Manifest good = prepare(new byte[] {8, 9, 10});
        FileId missing = new FileId("b".repeat(64));
        Files.createDirectories(directory(missing));
        FileRecovery.Report report = recover();
        assertEquals(List.of(good.fileId()), report.verifiedFiles());
        assertEquals(missing, report.failedFiles().get(0).fileId());
        assertInstanceOf(NoSuchFileException.class, report.failedFiles().get(0).cause());
        assertFalse(commits.isVerifiedComplete(missing));
    }

    @Test
    void unexpectedNamesAndRegularFilesAreIgnoredWithoutModification() throws Exception {
        Path files = Files.createDirectories(data.resolve("files"));
        Files.createDirectory(files.resolve("not-a-file-id"));
        String uppercase = "D".repeat(64);
        Files.createDirectory(files.resolve(uppercase));
        String regularId = "c".repeat(64);
        Path regular = Files.writeString(files.resolve(regularId), "keep");
        FileRecovery.Report report = recover();
        assertTrue(report.verifiedFiles().isEmpty());
        assertTrue(report.failedFiles().isEmpty());
        assertEquals(Set.of("not-a-file-id", uppercase, regularId), Set.copyOf(report.ignoredEntries()));
        assertEquals("keep", Files.readString(regular));
    }

    @Test
    void invalidStorageRootFailsScanInsteadOfReportingSuccessfulEmptyRecovery() throws Exception {
        Path files = Files.writeString(data.resolve("files"), "keep");
        assertThrows(IOException.class, this::recover);
        assertEquals("keep", Files.readString(files));
    }

    @Test
    void refusesRecoveryAfterSessionAlreadyHasVerifiedFiles() throws Exception {
        Manifest manifest = prepare(new byte[] {10, 20, 30});
        commits.commit(manifest.fileId());
        assertThrows(IllegalStateException.class, this::recover);
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
    }
}
