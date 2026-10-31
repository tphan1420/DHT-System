package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class ManifestStoreTest {
    @TempDir Path temporary;

    private final FileId id = new FileId("a".repeat(64));

    private Manifest manifest(String name) {
        return new Manifest(1, id, 3, Manifest.CHUNK_SIZE, List.of("b".repeat(64)), name);
    }

    private Path path(FileId fileId) {
        return temporary.resolve("files").resolve(fileId.hex()).resolve("manifest.json");
    }

    private void assertNoTemporaryFiles() throws IOException {
        try (var files = Files.list(temporary.resolve("tmp"))) {
            assertEquals(0, files.count());
        }
    }

    @Test
    void persistsMetadataWithoutCreatingChunks() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Manifest expected = manifest("notes.txt");
        assertEquals(ManifestStore.PutResult.STORED, store.put(expected));
        assertEquals(expected, store.get(id));
        assertEquals(expected, ManifestJsonCodec.read(path(id)));
        assertFalse(Files.exists(path(id).getParent().resolve("chunks")));
        assertNoTemporaryFiles();
    }

    @Test
    void readsMetadataAfterReopeningStore() throws Exception {
        new ManifestStore(temporary).put(manifest("first.txt"));
        assertEquals(manifest("first.txt"), new ManifestStore(temporary).get(id));
    }

    @Test
    void repeatedPutPreservesExistingBytesAndFirstName() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        store.put(manifest("first.txt"));
        byte[] original = Files.readAllBytes(path(id));
        assertEquals(ManifestStore.PutResult.ALREADY_PRESENT, store.put(manifest("first.txt")));
        assertEquals(ManifestStore.PutResult.ALREADY_PRESENT, store.put(manifest("renamed.txt")));
        assertEquals("first.txt", store.get(id).fileName());
        assertArrayEquals(original, Files.readAllBytes(path(id)));
        assertNoTemporaryFiles();
    }

    @Test
    void rejectsDifferentSizeOrHashesWithoutReplacingOriginal() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        store.put(manifest("original.txt"));
        Manifest differentSize = new Manifest(1, id, 4, Manifest.CHUNK_SIZE,
                List.of("b".repeat(64)), "other.txt");
        Manifest differentHash = new Manifest(1, id, 3, Manifest.CHUNK_SIZE,
                List.of("c".repeat(64)), "other.txt");
        assertEquals(ManifestStore.PutResult.CONFLICT, store.put(differentSize));
        assertEquals(ManifestStore.PutResult.CONFLICT, store.put(differentHash));
        assertEquals(manifest("original.txt"), store.get(id));
        assertNoTemporaryFiles();
    }

    @Test
    void keepsDifferentFileIdsSeparate() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Manifest second = new Manifest(1, new FileId("d".repeat(64)), 3,
                Manifest.CHUNK_SIZE, List.of("e".repeat(64)), "second.txt");
        store.put(manifest("first.txt"));
        store.put(second);
        assertEquals(manifest("first.txt"), store.get(id));
        assertEquals(second, store.get(second.fileId()));
    }

    @Test
    void supportsEmptyFileMetadataWithoutClaimingContentCompletion() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Manifest empty = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0,
                Manifest.CHUNK_SIZE, List.of(), "empty.txt");
        assertEquals(ManifestStore.PutResult.STORED, store.put(empty));
        assertEquals(empty, store.get(empty.fileId()));
        assertFalse(Files.exists(path(empty.fileId()).getParent().resolve("chunks")));
    }

    @Test
    void missingMetadataIsReported() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        assertThrows(NoSuchFileException.class, () -> store.get(id));
        assertFalse(Files.exists(path(id)));
    }

    @Test
    void corruptExistingMetadataIsReportedAndNeverOverwritten() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Files.createDirectories(path(id).getParent());
        byte[] corrupt = new byte[] {0, 1, 2};
        Files.write(path(id), corrupt);
        assertThrows(IOException.class, () -> store.get(id));
        assertThrows(IOException.class, () -> store.put(manifest("good.txt")));
        assertArrayEquals(corrupt, Files.readAllBytes(path(id)));
        assertNoTemporaryFiles();
    }

    @Test
    void rejectsMetadataWhoseIdDoesNotMatchStoragePath() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Manifest other = new Manifest(1, new FileId("f".repeat(64)), 3,
                Manifest.CHUNK_SIZE, List.of("b".repeat(64)), "other.txt");
        Files.createDirectories(path(id).getParent());
        ManifestJsonCodec.writeNew(path(id), other);
        assertThrows(IOException.class, () -> store.get(id));
        assertThrows(IOException.class, () -> store.put(manifest("good.txt")));
        assertEquals(other, ManifestJsonCodec.read(path(id)));
        assertNoTemporaryFiles();
    }

    @Test
    void simultaneousEquivalentPutsPublishOnlyOneManifest() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        List<Callable<ManifestStore.PutResult>> tasks = new ArrayList<>();
        for (int index = 0; index < 16; index++) {
            String name = "file-" + index + ".txt";
            tasks.add(() -> store.put(manifest(name)));
        }
        int stored = 0;
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Future<ManifestStore.PutResult> result : workers.invokeAll(tasks)) {
                ManifestStore.PutResult value = result.get();
                if (value == ManifestStore.PutResult.STORED) stored++;
                else assertEquals(ManifestStore.PutResult.ALREADY_PRESENT, value);
            }
        }
        assertEquals(1, stored);
        assertTrue(store.get(id).sameContentMetadata(manifest("ignored.txt")));
        assertNoTemporaryFiles();
    }

    @Test
    void simultaneousConflictingPutsKeepOneWholeManifest() throws Exception {
        ManifestStore store = new ManifestStore(temporary);
        Manifest first = manifest("first.txt");
        Manifest second = new Manifest(1, id, 4, Manifest.CHUNK_SIZE,
                List.of("c".repeat(64)), "second.txt");
        List<Callable<ManifestStore.PutResult>> tasks = List.of(
                () -> store.put(first), () -> store.put(second));
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<ManifestStore.PutResult> results = new ArrayList<>();
            for (var task : workers.invokeAll(tasks)) results.add(task.get());
            assertEquals(1, results.stream().filter(r -> r == ManifestStore.PutResult.STORED).count());
            assertEquals(1, results.stream().filter(r -> r == ManifestStore.PutResult.CONFLICT).count());
        }
        Manifest actual = store.get(id);
        assertTrue(actual.equals(first) || actual.equals(second));
        assertNoTemporaryFiles();
    }

    @Test
    void sharedDirectoryKeepsManifestAndChunkTogether() throws Exception {
        ManifestStore manifests = new ManifestStore(temporary);
        ChunkStore chunks = new ChunkStore(temporary);
        byte[] bytes = new byte[] {1, 2, 3};
        Path source = Files.write(temporary.resolve("source.bin"), bytes);
        String hash = kadshare.util.HashUtils.sha256(source);
        Manifest value = new Manifest(1, new FileId(hash), 3, Manifest.CHUNK_SIZE,
                List.of(hash), "source.bin");
        manifests.put(value);
        chunks.put(manifests.get(value.fileId()), 0,
                new java.io.ByteArrayInputStream(bytes), bytes.length);
        assertArrayEquals(bytes, chunks.readVerified(manifests.get(value.fileId()), 0));
        assertEquals(value, manifests.get(value.fileId()));
        assertNoTemporaryFiles();
    }
}
