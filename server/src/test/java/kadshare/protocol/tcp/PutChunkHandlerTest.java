package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PutChunkHandlerTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileCommitService commits;
    private KtpRequestHandler handler;
    private Manifest manifest;
    private final byte[] bytes = {1, 2, 3};

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        handler = new KtpRequestHandler(manifests, chunks, commits);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        manifest = new Manifest(1, new FileId(hash), bytes.length, Manifest.CHUNK_SIZE,
                List.of(hash), "test.bin");
        manifests.put(manifest);
    }

    private byte[] request(FileId fileId, long index, byte[] chunk) throws Exception {
        return frame(ByteBuffer.allocate(36 + chunk.length)
                .put(fileId.toBytes()).putInt((int) index).put(chunk).array());
    }

    private byte[] frame(byte[] body) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(5, 51, body.length));
        output.write(body);
        return output.toByteArray();
    }

    private void invoke(byte[] request, StatusCode status) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(new ByteArrayInputStream(request), output);
        ByteArrayInputStream response = new ByteArrayInputStream(output.toByteArray());
        assertEquals(new KtpHeader(0x85, 51, 1), KtpFrameCodec.readHeader(response));
        assertEquals(status.code(), response.read());
        assertEquals(-1, response.read());
    }

    private void assertNoTemporaryFiles() throws Exception {
        try (var entries = Files.list(temporary.resolve("tmp"))) {
            assertEquals(0, entries.count());
        }
    }

    @Test
    void storesChunkAndRepeatedRequestIsIdempotentWithoutCompletingFile() throws Exception {
        byte[] request = request(manifest.fileId(), 0, bytes);
        invoke(request, StatusCode.OK);
        invoke(request, StatusCode.OK);
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertNoTemporaryFiles();
    }

    @Test
    void rejectsHashMismatchWithoutPublishingAndAllowsRetry() throws Exception {
        invoke(request(manifest.fileId(), 0, new byte[] {1, 0, 3}), StatusCode.HASH_MISMATCH);
        assertThrows(java.nio.file.NoSuchFileException.class, () -> chunks.readVerified(manifest, 0));
        assertNoTemporaryFiles();
        invoke(request(manifest.fileId(), 0, bytes), StatusCode.OK);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 4096, 2_147_483_648L, 4_294_967_295L})
    void rejectsInvalidUnsignedIndex(long index) throws Exception {
        invoke(request(manifest.fileId(), index, bytes), StatusCode.BAD_REQUEST);
        assertNoTemporaryFiles();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2, 4})
    void rejectsSizeDifferentFromManifest(int length) throws Exception {
        assertThrows(IOException.class, () -> invoke(request(manifest.fileId(), 0, new byte[length]), StatusCode.BAD_REQUEST));
        assertNoTemporaryFiles();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 31, 35})
    void rejectsShortPrefix(int length) throws Exception {
        assertThrows(IOException.class, () -> invoke(frame(new byte[length]), StatusCode.BAD_REQUEST));
    }

    @Test
    void rejectsOversizedChunk() throws Exception {
        assertThrows(IOException.class, () -> invoke(request(manifest.fileId(), 0,
                new byte[Manifest.CHUNK_SIZE + 1]), StatusCode.TOO_LARGE));
    }

    @Test
    void unknownManifestReturnsNotFound() throws Exception {
        invoke(request(new FileId("a".repeat(64)), 0, bytes), StatusCode.NOT_FOUND);
    }

    @Test
    void truncatedChunkCleansTemporaryAndDoesNotRespond() throws Exception {
        byte[] request = request(manifest.fileId(), 0, bytes);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        assertThrows(EOFException.class, () -> handler.handle(new ByteArrayInputStream(
                request, 0, request.length - 1), output));
        assertEquals(0, output.size());
        assertThrows(java.nio.file.NoSuchFileException.class, () -> chunks.readVerified(manifest, 0));
        assertNoTemporaryFiles();
    }

    @Test
    void earlyStorageFailureStillConsumesExactlyDeclaredBody() throws Exception {
        Files.delete(temporary.resolve("tmp"));
        Files.writeString(temporary.resolve("tmp"), "blocker");
        byte[] request = request(manifest.fileId(), 0, bytes);
        byte[] withNext = java.util.Arrays.copyOf(request, request.length + 1);
        withNext[request.length] = 99;
        ByteArrayInputStream input = new ByteArrayInputStream(withNext);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(input, output);
        ByteArrayInputStream response = new ByteArrayInputStream(output.toByteArray());
        assertEquals(new KtpHeader(0x85, 51, 1), KtpFrameCodec.readHeader(response));
        assertEquals(StatusCode.INTERNAL_ERROR.code(), response.read());
        assertEquals(99, input.read());
    }
}
