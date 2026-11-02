package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestJsonCodec;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PutManifestHandlerTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private FileCommitService commits;
    private KtpRequestHandler handler;

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        ChunkStore chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        handler = new KtpRequestHandler(manifests, chunks, commits);
    }

    private Manifest manifest(String name) {
        return new Manifest(1, new FileId("a".repeat(64)), 3, Manifest.CHUNK_SIZE,
                List.of("b".repeat(64)), name);
    }

    private byte[] request(byte[] body) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(4, 0xFFFF_FFFFL, body.length));
        output.write(body);
        return output.toByteArray();
    }

    private byte[] invoke(byte[] request, StatusCode status) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(new ByteArrayInputStream(request), output);
        ByteArrayInputStream response = new ByteArrayInputStream(output.toByteArray());
        KtpHeader header = KtpFrameCodec.readHeader(response);
        assertEquals(0x84, header.type());
        assertEquals(0xFFFF_FFFFL, header.requestId());
        assertEquals(status.code(), response.read());
        byte[] body = response.readAllBytes();
        assertEquals(1 + body.length, header.payloadLength());
        assertEquals(status == StatusCode.OK ? 32 : 0, body.length);
        return body;
    }

    @Test
    void storesMetadataAndReturnsIdWithoutMarkingFileComplete() throws Exception {
        Manifest manifest = manifest("first.bin");
        assertArrayEquals(manifest.fileId().toBytes(),
                invoke(request(ManifestJsonCodec.encode(manifest)), StatusCode.OK));
        assertEquals(manifest, manifests.get(manifest.fileId()));
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        assertFalse(Files.exists(temporary.resolve("files").resolve(manifest.fileId().hex())
                .resolve("chunks")));
    }

    @Test
    void repeatedMetadataIsIdempotentAndKeepsOriginalName() throws Exception {
        Manifest first = manifest("first.bin");
        invoke(request(ManifestJsonCodec.encode(first)), StatusCode.OK);
        invoke(request(ManifestJsonCodec.encode(manifest("renamed.bin"))), StatusCode.OK);
        assertEquals(first, manifests.get(first.fileId()));
    }

    @Test
    void rejectsConflictingMetadataWithoutChangingStoredManifest() throws Exception {
        Manifest first = manifest("first.bin");
        invoke(request(ManifestJsonCodec.encode(first)), StatusCode.OK);
        Manifest conflict = new Manifest(1, first.fileId(), 4, Manifest.CHUNK_SIZE,
                List.of("c".repeat(64)), "conflict.bin");
        invoke(request(ManifestJsonCodec.encode(conflict)), StatusCode.CONFLICT);
        assertEquals(first, manifests.get(first.fileId()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "{}", "[]", "{\"version\":2}"})
    void rejectsInvalidJson(String json) throws Exception {
        invoke(request(json.getBytes(StandardCharsets.UTF_8)), StatusCode.BAD_REQUEST);
        assertFalse(Files.exists(temporary.resolve("files")));
    }

    @Test
    void rejectsInvalidUtf8() throws Exception {
        invoke(request(new byte[] {(byte) 0xC3, 0x28}), StatusCode.BAD_REQUEST);
    }

    @Test
    void rejectsManifestOverCommandLimit() throws Exception {
        assertThrows(IOException.class, () -> invoke(request(new byte[Manifest.MAX_JSON_BYTES + 1]), StatusCode.TOO_LARGE));
        assertFalse(Files.exists(temporary.resolve("files")));
    }

    @Test
    void truncatedBodyDoesNotPublishOrRespond() throws Exception {
        byte[] request = request(ManifestJsonCodec.encode(manifest("first.bin")));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        assertThrows(EOFException.class, () -> handler.handle(
                new ByteArrayInputStream(request, 0, request.length - 1), output));
        assertEquals(0, output.size());
        assertFalse(Files.exists(temporary.resolve("files")));
    }

    @Test
    void storageFailureReturnsInternalErrorAndDoesNotMarkComplete() throws Exception {
        Files.delete(temporary.resolve("tmp"));
        Files.writeString(temporary.resolve("tmp"), "blocker");
        Manifest manifest = manifest("first.bin");
        invoke(request(ManifestJsonCodec.encode(manifest)), StatusCode.INTERNAL_ERROR);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void responseWriteFailureDoesNotSendSecondResponseOrUndoStoredMetadata() throws Exception {
        Manifest manifest = manifest("first.bin");
        int[] attempts = {0};
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                attempts[0]++;
                throw new IOException("disconnected");
            }
        };
        assertThrows(IOException.class, () -> handler.handle(new ByteArrayInputStream(
                request(ManifestJsonCodec.encode(manifest))), output));
        assertEquals(1, attempts[0]);
        assertEquals(manifest, manifests.get(manifest.fileId()));
        invoke(request(ManifestJsonCodec.encode(manifest)), StatusCode.OK);
    }
}
