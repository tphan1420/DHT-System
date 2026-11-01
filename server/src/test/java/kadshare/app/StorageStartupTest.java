package kadshare.app;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class StorageStartupTest {
    @TempDir Path temporary;

    private Path data() {
        return temporary.resolve("data");
    }

    private Manifest prepare(byte[] bytes) throws Exception {
        Path source = Files.createTempFile(temporary, "source-", ".bin");
        Files.write(source, bytes);
        var built = ManifestBuilder.build(source,
                temporary.resolve("prepared-" + source.getFileName()));
        ManifestStore manifests = new ManifestStore(data());
        ChunkStore chunks = new ChunkStore(data());
        manifests.put(built.manifest());
        for (int index = 0; index < built.manifest().chunkCount(); index++) {
            try (var input = Files.newInputStream(built.chunks().get(index))) {
                chunks.put(built.manifest(), index, input,
                        built.manifest().expectedChunkSize(index));
            }
        }
        return built.manifest();
    }

    private Path fileDirectory(FileId fileId) {
        return data().resolve("files").resolve(fileId.hex());
    }

    @Test
    void startsWithFreshEmptyStorage() throws Exception {
        FileCommitService storage = NodeMain.recoverStorage(data());
        assertFalse(storage.isVerifiedComplete(new FileId("a".repeat(64))));
        assertFalse(Files.exists(data().resolve("files")));
    }

    @Test
    void restoresReadinessAndSnapshotForValidStoredFile() throws Exception {
        Manifest manifest = prepare(new byte[] {1, 2, 3});
        FileCommitService storage = NodeMain.recoverStorage(data());
        assertTrue(storage.isVerifiedComplete(manifest.fileId()));
        assertTrue(Files.readString(fileDirectory(manifest.fileId()).resolve("state.json"))
                .contains("\"state\":\"VERIFIED_COMPLETE\""));
    }

    @Test
    void partialFileDoesNotStopRecoveryOfValidFile() throws Exception {
        Manifest valid = prepare(new byte[] {4, 5, 6});
        Manifest partial = prepare(new byte[] {7, 8, 9});
        Files.delete(fileDirectory(partial.fileId()).resolve("chunks/00000000.chunk"));
        new FileStateStore(data()).write(partial.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
        FileCommitService storage = NodeMain.recoverStorage(data());
        assertTrue(storage.isVerifiedComplete(valid.fileId()));
        assertFalse(storage.isVerifiedComplete(partial.fileId()));
        assertTrue(Files.exists(fileDirectory(partial.fileId()).resolve("manifest.json")));
    }

    @Test
    void newStartupRevalidatesCorruptionInsteadOfTrustingOldState() throws Exception {
        Manifest manifest = prepare(new byte[] {10, 20, 30});
        assertTrue(NodeMain.recoverStorage(data()).isVerifiedComplete(manifest.fileId()));
        Path chunk = fileDirectory(manifest.fileId()).resolve("chunks/00000000.chunk");
        byte[] corrupt = {10, 0, 30};
        Files.write(chunk, corrupt);
        FileCommitService restarted = NodeMain.recoverStorage(data());
        assertFalse(restarted.isVerifiedComplete(manifest.fileId()));
        assertArrayEquals(corrupt, Files.readAllBytes(chunk));
    }

    @Test
    void invalidStorageRootPropagatesStartupFailure() throws Exception {
        Files.createDirectories(data());
        Path blocker = Files.writeString(data().resolve("files"), "keep");
        assertThrows(IOException.class, () -> NodeMain.recoverStorage(data()));
        assertEquals("keep", Files.readString(blocker));
    }
}
