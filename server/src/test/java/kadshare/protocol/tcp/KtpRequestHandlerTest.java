package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileStateStore;
import kadshare.storage.FileCommitService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class KtpRequestHandlerTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private KtpRequestHandler handler;
    private FileCommitService commits;

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        ChunkStore chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        handler = new KtpRequestHandler(manifests, chunks, commits);
    }

    private Manifest saveManifest() throws Exception {
        Manifest manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256),
                0, Manifest.CHUNK_SIZE, List.of(), "empty.txt");
        manifests.put(manifest);
        commits.commit(manifest.fileId());
        return manifest;
    }

    private byte[] request(int type, long requestId, byte[] body) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(type, requestId, body.length));
        output.write(body);
        return output.toByteArray();
    }

    private byte[] invoke(byte[] request) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(new ByteArrayInputStream(request), output);
        return output.toByteArray();
    }

    private void assertError(byte[] response, int type, long requestId, StatusCode status)
            throws Exception {
        ByteArrayInputStream input = new ByteArrayInputStream(response);
        assertEquals(new KtpHeader(type, requestId, 1), KtpFrameCodec.readHeader(input));
        assertEquals(status.code(), input.read());
        assertEquals(-1, input.read());
    }

    @Test
    void refusesManifestBeforeFileIsVerifiedComplete() throws Exception {
        Manifest manifest = new Manifest(1, new FileId("a".repeat(64)),
                3, Manifest.CHUNK_SIZE, List.of("b".repeat(64)), "partial.bin");
        manifests.put(manifest);
        assertError(invoke(request(1, 40, manifest.fileId().toBytes())),
                0x81, 40, StatusCode.NOT_FOUND);
    }

    @Test
    void returnsVerifiedManifestWithUnsignedRequestId() throws Exception {
        Manifest manifest = saveManifest();
        ByteArrayInputStream response = new ByteArrayInputStream(
                invoke(request(1, 0xFFFF_FFFFL, manifest.fileId().toBytes())));
        KtpHeader header = KtpFrameCodec.readHeader(response);
        assertEquals(0x81, header.type());
        assertEquals(0xFFFF_FFFFL, header.requestId());
        assertEquals(StatusCode.OK.code(), response.read());
        byte[] json = response.readAllBytes();
        assertEquals(1 + json.length, header.payloadLength());
        assertEquals(manifest, ManifestJsonCodec.decode(json));
    }

    @Test
    void returnsOnlyNotFoundStatusForMissingManifest() throws Exception {
        assertError(invoke(request(1, 41, new byte[32])), 0x81, 41, StatusCode.NOT_FOUND);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 31, 33, 65_536})
    void rejectsWrongRequestLength(int length) throws Exception {
        assertError(invoke(request(1, 42, new byte[length])),
                0x81, 42, StatusCode.BAD_REQUEST);
    }

    @Test
    void returnsErrorForUnknownType() throws Exception {
        assertError(invoke(request(0x70, 43, new byte[] {1, 2})),
                0xFF, 43, StatusCode.BAD_REQUEST);
    }

    @Test
    void returnsInternalErrorForCorruptStoredManifest() throws Exception {
        Manifest manifest = saveManifest();
        Files.writeString(temporary.resolve("files").resolve(manifest.fileId().hex())
                .resolve("manifest.json"), "broken JSON");
        assertError(invoke(request(1, 44, manifest.fileId().toBytes())),
                0x81, 44, StatusCode.INTERNAL_ERROR);
    }

    @Test
    void doesNotRespondToTruncatedRequest() throws Exception {
        byte[] complete = request(1, 45, new byte[32]);
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        assertThrows(EOFException.class, () -> handler.handle(
                new ByteArrayInputStream(complete, 0, complete.length - 1), response));
        assertEquals(0, response.size());
    }

    @Test
    void doesNotRespondToMalformedHeader() throws Exception {
        byte[] bytes = request(1, 46, new byte[32]);
        bytes[0] = 'X';
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        assertThrows(IOException.class,
                () -> handler.handle(new ByteArrayInputStream(bytes), response));
        assertEquals(0, response.size());
    }

    @Test
    void consumesOnlyOneRequest() throws Exception {
        byte[] one = request(1, 47, new byte[32]);
        ByteArrayOutputStream combined = new ByteArrayOutputStream();
        combined.write(one);
        combined.write(one);
        ByteArrayInputStream input = new ByteArrayInputStream(combined.toByteArray());
        handler.handle(input, new ByteArrayOutputStream());
        assertEquals(one.length, input.available());
    }

    @Test
    void propagatesWriteFailureWithoutAttemptingSecondResponse() throws Exception {
        int[] attempts = {0};
        OutputStream broken = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                attempts[0]++;
                throw new IOException("disconnected");
            }
        };
        assertThrows(IOException.class, () -> handler.handle(
                new ByteArrayInputStream(request(1, 48, new byte[32])), broken));
        assertEquals(1, attempts[0]);
    }

    @Test
    void servesFragmentedRequestThroughRealTcpConnection() throws Exception {
        Manifest manifest = saveManifest();
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(3000);
            FutureTask<Void> task = new FutureTask<>(() -> {
                try (Socket accepted = server.accept()) {
                    accepted.setSoTimeout(3000);
                    InputStream fragmented = new FilterInputStream(accepted.getInputStream()) {
                        @Override
                        public int read(byte[] buffer, int offset, int length) throws IOException {
                            return super.read(buffer, offset, Math.min(length, 1));
                        }
                    };
                    handler.handle(fragmented, accepted.getOutputStream());
                    accepted.getOutputStream().flush();
                }
                return null;
            });
            Thread worker = Thread.ofVirtual().start(task);
            try (Socket client = new Socket(server.getInetAddress(), server.getLocalPort())) {
                client.setSoTimeout(3000);
                client.getOutputStream().write(request(1, 49, manifest.fileId().toBytes()));
                client.getOutputStream().flush();
                InputStream input = client.getInputStream();
                KtpHeader response = KtpFrameCodec.readHeader(input);
                assertEquals(0x81, response.type());
                assertEquals(49, response.requestId());
                assertEquals(0, input.read());
                byte[] json = input.readNBytes(response.payloadLength() - 1);
                assertEquals(manifest, ManifestJsonCodec.decode(json));
                assertEquals(-1, input.read());
                task.get(3, TimeUnit.SECONDS);
            } finally {
                task.cancel(true);
                worker.join(3000);
                assertFalse(worker.isAlive());
            }
        }
    }
}
