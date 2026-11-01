package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.util.HashUtils;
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
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class FileVerifierTest {
    @TempDir Path temporary;

    private String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private Manifest singleChunk(byte[] bytes, FileId fileId) throws Exception {
        return new Manifest(1, fileId, bytes.length, Manifest.CHUNK_SIZE,
                List.of(hash(bytes)), "file.bin");
    }

    private Path chunkPath(Manifest manifest, int index) {
        return temporary.resolve("data/files").resolve(manifest.fileId().hex())
                .resolve("chunks").resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 8192, 262144, 262145, 524288, 600000})
    void verifiesStoredFileIncludingEmptyAndLastShortChunk(int size) throws Exception {
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        Path source = Files.write(temporary.resolve("source.bin"), bytes);
        var built = ManifestBuilder.build(source, temporary.resolve("prepared"));
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        ManifestStore manifests = new ManifestStore(temporary.resolve("data"));
        manifests.put(built.manifest());
        Manifest manifest = manifests.get(built.manifest().fileId());
        for (int index = 0; index < built.chunks().size(); index++) {
            try (var input = Files.newInputStream(built.chunks().get(index))) {
                chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        assertDoesNotThrow(() -> FileVerifier.verify(manifest, chunks));
        assertDoesNotThrow(() -> FileVerifier.verify(manifest, chunks));
        assertEquals(manifest, manifests.get(manifest.fileId()));
        for (int index = 0; index < manifest.chunkCount(); index++) {
            assertArrayEquals(Files.readAllBytes(built.chunks().get(index)),
                    Files.readAllBytes(chunkPath(manifest, index)));
        }
    }

    @Test
    void rejectsWrongWholeFileIdEvenWhenChunkIsValidAndKeepsData() throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = singleChunk(bytes, new FileId("0".repeat(64)));
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
        assertThrows(IOException.class, () -> FileVerifier.verify(manifest, chunks));
        assertArrayEquals(bytes, Files.readAllBytes(chunkPath(manifest, 0)));
    }

    @Test
    void missingLaterChunkFailsWithoutDeletingEarlierChunks() throws Exception {
        byte[] bytes = new byte[600000];
        new Random(7).nextBytes(bytes);
        Path source = Files.write(temporary.resolve("source.bin"), bytes);
        var built = ManifestBuilder.build(source, temporary.resolve("prepared"));
        Manifest manifest = built.manifest();
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        byte[] first = Files.readAllBytes(built.chunks().get(0));
        chunks.put(manifest, 0, new ByteArrayInputStream(first), first.length);
        assertThrows(NoSuchFileException.class, () -> FileVerifier.verify(manifest, chunks));
        assertArrayEquals(first, chunks.readVerified(manifest, 0));
        assertFalse(Files.exists(chunkPath(manifest, 1)));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 4})
    void rejectsChunkWithWrongSize(int actualSize) throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = singleChunk(bytes, new FileId(hash(bytes)));
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        Files.write(chunkPath(manifest, 0), Arrays.copyOf(bytes, actualSize));
        assertThrows(IOException.class, () -> FileVerifier.verify(manifest, chunks));
    }

    @Test
    void rejectsSameSizeCorruption() throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = singleChunk(bytes, new FileId(hash(bytes)));
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        Files.write(chunkPath(manifest, 0), new byte[] {1, 9, 3});
        assertThrows(IOException.class, () -> FileVerifier.verify(manifest, chunks));
    }

    @Test
    void swappedChunksWithMatchingPerChunkHashesStillFailWholeFileId() throws Exception {
        byte[] first = new byte[Manifest.CHUNK_SIZE];
        byte[] second = new byte[Manifest.CHUNK_SIZE];
        Arrays.fill(first, (byte) 1);
        Arrays.fill(second, (byte) 2);
        Path source = temporary.resolve("original.bin");
        try (var output = Files.newOutputStream(source)) {
            output.write(first);
            output.write(second);
        }
        Manifest manifest = new Manifest(1, new FileId(HashUtils.sha256(source)),
                Files.size(source), Manifest.CHUNK_SIZE,
                List.of(hash(second), hash(first)), "original.bin");
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        chunks.put(manifest, 0, new ByteArrayInputStream(second), second.length);
        chunks.put(manifest, 1, new ByteArrayInputStream(first), first.length);
        assertArrayEquals(second, chunks.readVerified(manifest, 0));
        assertArrayEquals(first, chunks.readVerified(manifest, 1));
        assertThrows(IOException.class, () -> FileVerifier.verify(manifest, chunks));
    }

    @Test
    void canVerifyAgainAfterMissingChunkArrives() throws Exception {
        byte[] bytes = {5, 6, 7};
        Manifest manifest = singleChunk(bytes, new FileId(hash(bytes)));
        ChunkStore chunks = new ChunkStore(temporary.resolve("data"));
        assertThrows(NoSuchFileException.class, () -> FileVerifier.verify(manifest, chunks));
        chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        assertDoesNotThrow(() -> FileVerifier.verify(manifest, chunks));
    }
}
