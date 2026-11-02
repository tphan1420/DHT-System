package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import kadshare.util.HashUtils;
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
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class GetChunkHandlerTest {
    @TempDir Path temporary;
    private ManifestStore manifests;
    private ChunkStore chunks;
    private FileCommitService commits;
    private FileStateStore states;
    private KtpRequestHandler handler;

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        chunks = new ChunkStore(temporary);
        states = new FileStateStore(temporary);
        commits = new FileCommitService(manifests, chunks, states);
        handler = new KtpRequestHandler(manifests, chunks, commits);
    }

    private byte[] content(int length) {
        byte[] bytes = new byte[length];
        new Random(77).nextBytes(bytes);
        return bytes;
    }

    private Manifest prepare(byte[] bytes, boolean complete) throws Exception {
        Path source = Files.createTempFile(temporary, "source-", ".bin");
        Files.write(source, bytes);
        var built = ManifestBuilder.build(source, temporary.resolve("prepared-" + source.getFileName()));
        Manifest manifest = built.manifest();
        manifests.put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        if (complete) {
            commits.commit(manifest.fileId());
        }
        return manifest;
    }

    private Path chunkPath(Manifest manifest, int index) {
        return temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks")
                .resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    private byte[] request(FileId fileId, long index) throws Exception {
        byte[] body = ByteBuffer.allocate(36).put(fileId.toBytes()).putInt((int) index).array();
        return frame(3, body);
    }

    private byte[] frame(int type, byte[] body) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(type, 0xFFFF_FFFFL, body.length));
        output.write(body);
        return output.toByteArray();
    }

    private byte[] invoke(byte[] request) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        handler.handle(new ByteArrayInputStream(request), output);
        return output.toByteArray();
    }

    private byte[] readResponse(InputStream input, int type, StatusCode status) throws Exception {
        KtpHeader header = KtpFrameCodec.readHeader(input);
        assertEquals(type, header.type());
        assertEquals(0xFFFF_FFFFL, header.requestId());
        assertEquals(status.code(), input.read());
        byte[] body = input.readNBytes(header.payloadLength() - 1);
        assertEquals(header.payloadLength() - 1, body.length);
        assertEquals(-1, input.read());
        if (status != StatusCode.OK) {
            assertEquals(1, header.payloadLength());
            assertEquals(0, body.length);
        }
        return body;
    }

    private void assertStatus(Manifest manifest, long index, StatusCode status) throws Exception {
        readResponse(new ByteArrayInputStream(invoke(request(manifest.fileId(), index))), 0x83, status);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void returnsExactFullOrFinalChunk(int index) throws Exception {
        byte[] original = content(600_000);
        Manifest manifest = prepare(original, true);
        byte[] received = readResponse(new ByteArrayInputStream(
                invoke(request(manifest.fileId(), index))), 0x83, StatusCode.OK);
        int start = index * Manifest.CHUNK_SIZE;
        assertArrayEquals(Arrays.copyOfRange(original, start,
                start + manifest.expectedChunkSize(index)), received);
    }

    @ParameterizedTest
    @ValueSource(longs = {3, 4096, 2_147_483_648L, 4_294_967_295L})
    void rejectsInvalidUnsignedChunkIndex(long index) throws Exception {
        assertStatus(prepare(content(600_000), true), index, StatusCode.BAD_REQUEST);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 32, 35, 37})
    void rejectsWrongPayloadLength(int length) throws Exception {
        assertThrows(IOException.class, () -> invoke(frame(3, new byte[length])));
    }

    @Test
    void refusesAllStoredChunksUntilWholeFileIsCommitted() throws Exception {
        Manifest manifest = prepare(content(100), false);
        assertStatus(manifest, 0, StatusCode.NOT_FOUND);
        commits.commit(manifest.fileId());
        assertStatus(manifest, 0, StatusCode.OK);
    }

    @Test
    void doesNotTrustCompleteStateJsonInsteadOfSessionVerification() throws Exception {
        Manifest manifest = prepare(content(100), false);
        states.write(manifest.fileId(), FileStateStore.State.VERIFIED_COMPLETE);
        assertStatus(manifest, 0, StatusCode.NOT_FOUND);
    }

    @Test
    void returnsNotFoundForUnknownFile() throws Exception {
        readResponse(new ByteArrayInputStream(invoke(request(new FileId("a".repeat(64)), 0))),
                0x83, StatusCode.NOT_FOUND);
    }

    @Test
    void returnsNotFoundIfChunkDisappearsAfterCommit() throws Exception {
        Manifest manifest = prepare(content(100), true);
        Files.delete(chunkPath(manifest, 0));
        assertStatus(manifest, 0, StatusCode.NOT_FOUND);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        readResponse(new ByteArrayInputStream(invoke(frame(1, manifest.fileId().toBytes()))),
                0x81, StatusCode.NOT_FOUND);
    }

    @Test
    void refusesChunkWhoseHashChangedAfterCommit() throws Exception {
        byte[] bytes = content(100);
        Manifest manifest = prepare(bytes, true);
        bytes[0] ^= 1;
        Files.write(chunkPath(manifest, 0), bytes);
        assertStatus(manifest, 0, StatusCode.HASH_MISMATCH);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
        readResponse(new ByteArrayInputStream(invoke(frame(1, manifest.fileId().toBytes()))),
                0x81, StatusCode.NOT_FOUND);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 99, 101})
    void refusesChunkWhoseSizeChangedAfterCommit(int length) throws Exception {
        Manifest manifest = prepare(content(100), true);
        Files.write(chunkPath(manifest, 0), new byte[length]);
        assertStatus(manifest, 0, StatusCode.HASH_MISMATCH);
        assertFalse(commits.isVerifiedComplete(manifest.fileId()));
    }

    @Test
    void emptyFileHasNoChunkZero() throws Exception {
        assertStatus(prepare(new byte[0], true), 0, StatusCode.BAD_REQUEST);
    }

    @Test
    void truncatedIndexDoesNotProduceResponse() throws Exception {
        Manifest manifest = prepare(content(100), true);
        byte[] full = request(manifest.fileId(), 0);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        assertThrows(EOFException.class, () -> handler.handle(
                new ByteArrayInputStream(full, 0, full.length - 1), output));
        assertEquals(0, output.size());
    }

    @Test
    void doesNotAttemptSecondResponseWhenBadIndexResponseWriteFails() throws Exception {
        Manifest manifest = prepare(content(100), true);
        int[] attempts = {0};
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                attempts[0]++;
                throw new IOException("disconnected");
            }
        };
        assertThrows(IOException.class, () -> handler.handle(
                new ByteArrayInputStream(request(manifest.fileId(), 1)), output));
        assertEquals(1, attempts[0]);
    }

    @Test
    void readsFragmentedRequestAndWritesPayloadInBoundedBlocks() throws Exception {
        byte[] bytes = content(Manifest.CHUNK_SIZE);
        Manifest manifest = prepare(bytes, true);
        InputStream input = new FilterInputStream(new ByteArrayInputStream(request(manifest.fileId(), 0))) {
            @Override
            public int read(byte[] buffer, int offset, int length) throws IOException {
                return super.read(buffer, offset, Math.min(1, length));
            }
        };
        ByteArrayOutputStream output = new ByteArrayOutputStream() {
            @Override
            public synchronized void write(byte[] buffer, int offset, int length) {
                assertTrue(length <= 8192);
                super.write(buffer, offset, length);
            }
        };
        handler.handle(input, output);
        assertArrayEquals(bytes, readResponse(new ByteArrayInputStream(output.toByteArray()),
                0x83, StatusCode.OK));
    }

    @Test
    void retrievesManifestAndAllChunksOverSeparateTcpConnections() throws Exception {
        byte[] original = content(600_000);
        Manifest manifest = prepare(original, true);
        try (TcpServer server = new TcpServer(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                manifests, chunks, commits, 8, 5000)) {
            server.start();
            Manifest remote = ManifestJsonCodec.decode(exchange(server,
                    frame(1, manifest.fileId().toBytes()), 0x81));
            assertEquals(manifest, remote);
            ByteArrayOutputStream assembled = new ByteArrayOutputStream();
            for (int index = 0; index < remote.chunkCount(); index++) {
                byte[] received = exchange(server, request(remote.fileId(), index), 0x83);
                assertEquals(remote.expectedChunkSize(index), received.length);
                assembled.write(received);
            }
            byte[] actual = assembled.toByteArray();
            assertArrayEquals(original, actual);
            Path downloaded = temporary.resolve("downloaded.bin");
            Files.write(downloaded, actual);
            assertEquals(manifest.fileId().hex(), HashUtils.sha256(downloaded));
        }
    }

    private byte[] exchange(TcpServer server, byte[] request, int responseType) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.localPort()), 3000);
            socket.setSoTimeout(3000);
            socket.getOutputStream().write(request);
            socket.getOutputStream().flush();
            return readResponse(socket.getInputStream(), responseType, StatusCode.OK);
        }
    }
}
