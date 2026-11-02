package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FileReadLeaseTest {
    @TempDir Path root;

    private record Store(ManifestStore manifests, ChunkStore chunks, FileCommitService commits) { }

    private Store store() throws Exception {
        var manifests = new ManifestStore(root);
        var chunks = new ChunkStore(root);
        return new Store(manifests, chunks, new FileCommitService(manifests, chunks, new FileStateStore(root)));
    }

    private Manifest prepare(Store store, byte[] bytes) throws Exception {
        Path source = Files.write(root.resolve("source.bin"), bytes);
        var built = ManifestBuilder.build(source, root.resolve("staging"));
        store.manifests().put(built.manifest());
        for (int index = 0; index < built.manifest().chunkCount(); index++) {
            try (var input = Files.newInputStream(built.chunks().get(index))) {
                store.chunks().put(built.manifest(), index, input, built.manifest().expectedChunkSize(index));
            }
        }
        store.commits().commit(built.manifest().fileId());
        return built.manifest();
    }

    private Path chunk(Manifest manifest, int index) {
        return root.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks")
                .resolve(String.format(java.util.Locale.ROOT, "%08d.chunk", index));
    }

    @Test
    void readersShareLeaseAndCommitIsRefusedUntilAllReadersRelease() throws Exception {
        Store store = store();
        byte[] bytes = new byte[600_000];
        new java.util.Random(7).nextBytes(bytes);
        Manifest manifest = prepare(store, bytes);
        try (var first = store.commits().openVerifiedRead(manifest.fileId())) {
            var second = store.commits().openVerifiedRead(manifest.fileId());
            assertTrue(store.commits().hasActiveReaders(manifest.fileId()));
            assertArrayEquals(Arrays.copyOfRange(bytes, 524_288, 600_000), first.readChunk(2));
            assertThrows(FileCommitService.CommitInProgressException.class,
                    () -> store.commits().commit(manifest.fileId()));
            second.close();
            second.close();
            assertTrue(store.commits().hasActiveReaders(manifest.fileId()));
            assertThrows(IllegalStateException.class, () -> second.readChunk(0));
        }
        assertFalse(store.commits().hasActiveReaders(manifest.fileId()));
        assertEquals(manifest, store.commits().commit(manifest.fileId()));
    }

    @Test
    void unknownAndIncompleteFilesCannotAcquireReadyLease() throws Exception {
        Store store = store();
        assertThrows(java.nio.file.NoSuchFileException.class,
                () -> store.commits().openVerifiedRead(new FileId("a".repeat(64))));
        Manifest empty = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0, Manifest.CHUNK_SIZE,
                List.of(), "empty.bin");
        store.manifests().put(empty);
        assertThrows(FileCommitService.FileNotReadyException.class,
                () -> store.commits().openVerifiedRead(empty.fileId()));
        assertFalse(store.commits().hasActiveReaders(empty.fileId()));
    }

    @Test
    void corruptOrMissingChunkBeforeOpenRevokesReadinessAndReleasesLease() throws Exception {
        Store store = store();
        Manifest manifest = prepare(store, new byte[] {1, 2, 3});
        Files.write(chunk(manifest, 0), new byte[] {9, 9, 9});
        assertThrows(ChunkStore.CorruptChunkException.class,
                () -> store.commits().openVerifiedRead(manifest.fileId()));
        assertFalse(store.commits().hasActiveReaders(manifest.fileId()));
        assertFalse(store.commits().isVerifiedComplete(manifest.fileId()));
        Files.write(chunk(manifest, 0), new byte[] {1, 2, 3});
        store.commits().commit(manifest.fileId());
        Files.delete(chunk(manifest, 0));
        assertThrows(java.nio.file.NoSuchFileException.class,
                () -> store.commits().openVerifiedRead(manifest.fileId()));
        assertFalse(store.commits().hasActiveReaders(manifest.fileId()));
        assertFalse(store.commits().isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void readingAgainDetectsMutationAfterInitialVerification() throws Exception {
        Store store = store();
        Manifest manifest = prepare(store, new byte[] {1, 2, 3});
        try (var lease = store.commits().openVerifiedRead(manifest.fileId())) {
            Files.write(chunk(manifest, 0), new byte[] {7, 7, 7});
            assertThrows(ChunkStore.CorruptChunkException.class, () -> lease.readChunk(0));
            assertFalse(store.commits().isVerifiedComplete(manifest.fileId()));
        }
        assertFalse(store.commits().hasActiveReaders(manifest.fileId()));
    }
}
