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
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CommitFileHandlerTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileCommitService commits;
    private KtpRequestHandler handler;
    private final byte[] bytes = {1, 2, 3};

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        handler = new KtpRequestHandler(manifests, chunks, commits);
    }

    private Manifest prepare(boolean wrongFileId, boolean storeChunk) throws Exception {
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        Manifest manifest = new Manifest(1, new FileId(wrongFileId ? "a".repeat(64) : hash),
                bytes.length, Manifest.CHUNK_SIZE, List.of(hash), "test.bin");
        manifests.put(manifest);
        if (storeChunk) {
            chunks.put(manifest, 0, new ByteArrayInputStream(bytes), bytes.length);
        }
        return manifest;
    }

    private byte[] request(byte[] body) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(6, 62, body.length));
        output.write(body);
        return output.toByteArray();
    }

    private byte[] invoke(byte[] request, StatusCode status) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(new ByteArrayInputStream(request), output);
        ByteArrayInputStream response = new ByteArrayInputStream(output.toByteArray());
        KtpHeader header = KtpFrameCodec.readHeader(response);
        assertEquals(0x86, header.type());
        assertEquals(62, header.requestId());
        assertEquals(status.code(), response.read());
        byte[] body = response.readAllBytes();
        assertEquals(status == StatusCode.OK ? 33 : 1, header.payloadLength());
        assertEquals(header.payloadLength() - 1, body.length);
        return body;
    }

    @Test
    void verifiesWholeFileAndRepeatedCommitIsIdempotent() throws Exception {
        Manifest manifest = prepare(false, true);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertArrayEquals(manifest.fileId().toBytes(),
                invoke(request(manifest.fileId().toBytes()), StatusCode.OK));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        invoke(request(manifest.fileId().toBytes()), StatusCode.OK);
        assertArrayEquals(bytes, chunks.readVerified(manifest, 0));
    }

    @Test
    void missingManifestReturnsNotFound() throws Exception {
        invoke(request(new byte[32]), StatusCode.NOT_FOUND);
    }

    @Test
    void missingChunkDoesNotMakeFileReadable() throws Exception {
        Manifest manifest = prepare(false, false);
        invoke(request(manifest.fileId().toBytes()), StatusCode.NOT_FOUND);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void validChunksWithWrongWholeFileIdReturnHashMismatch() throws Exception {
        Manifest manifest = prepare(true, true);
        invoke(request(manifest.fileId().toBytes()), StatusCode.HASH_MISMATCH);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void corruptedChunkReturnsHashMismatchAndRemovesPreviousReadiness() throws Exception {
        Manifest manifest = prepare(false, true);
        invoke(request(manifest.fileId().toBytes()), StatusCode.OK);
        Files.write(temporary.resolve("files").resolve(manifest.fileId().hex())
                .resolve("chunks/00000000.chunk"), new byte[] {1, 0, 3});
        invoke(request(manifest.fileId().toBytes()), StatusCode.HASH_MISMATCH);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 31, 33})
    void rejectsInvalidPayloadLength(int length) throws Exception {
        assertThrows(IOException.class, () -> invoke(request(new byte[length]), StatusCode.BAD_REQUEST));
    }

    @Test
    void incompleteFileIdDoesNotRespond() throws Exception {
        byte[] request = request(new byte[32]);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        assertThrows(EOFException.class, () -> handler.handle(new ByteArrayInputStream(
                request, 0, request.length - 1), output));
        assertEquals(0, output.size());
    }

    @Test
    void stateWriteFailureDoesNotMakeFileReadableAndAllowsRetry() throws Exception {
        Manifest manifest = prepare(false, true);
        Files.delete(temporary.resolve("tmp"));
        Files.writeString(temporary.resolve("tmp"), "blocker");
        invoke(request(manifest.fileId().toBytes()), StatusCode.INTERNAL_ERROR);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        Files.delete(temporary.resolve("tmp"));
        Files.createDirectory(temporary.resolve("tmp"));
        invoke(request(manifest.fileId().toBytes()), StatusCode.OK);
    }

    @Test
    void lostResponseCanBeRetriedWithoutLosingCommittedFile() throws Exception {
        Manifest manifest = prepare(false, true);
        OutputStream broken = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("disconnected");
            }
        };
        assertThrows(IOException.class, () -> handler.handle(new ByteArrayInputStream(
                request(manifest.fileId().toBytes())), broken));
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
        invoke(request(manifest.fileId().toBytes()), StatusCode.OK);
    }

    @Test
    void emptyFileCanBeCommittedWithoutAnyChunks() throws Exception {
        Manifest manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256),
                0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        manifests.put(manifest);
        invoke(request(manifest.fileId().toBytes()), StatusCode.OK);
        assertTrue(commits.isVerifiedComplete(manifest.fileId()));
    }
}
