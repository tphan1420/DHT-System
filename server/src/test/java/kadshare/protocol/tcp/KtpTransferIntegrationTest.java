package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileRecovery;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class KtpTransferIntegrationTest {
    @TempDir Path temporary;

    private record Node(Path root, ManifestStore manifests, ChunkStore chunks,
                        FileCommitService commits, TcpServer server) implements AutoCloseable {
        @Override
        public void close() {
            server.close();
        }
    }

    private Node startNode(String name) throws Exception {
        Path root = temporary.resolve(name);
        ManifestStore manifests = new ManifestStore(root);
        ChunkStore chunks = new ChunkStore(root);
        FileCommitService commits = new FileCommitService(manifests, chunks, new FileStateStore(root));
        new FileRecovery(root, commits).recover();
        TcpServer server = new TcpServer(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                manifests, chunks, commits, 16, 5000);
        server.start();
        return new Node(root, manifests, chunks, commits, server);
    }

    private Socket connect(Node node) throws Exception {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), node.server().localPort()), 3000);
            socket.setSoTimeout(3000);
            return socket;
        } catch (Exception exception) {
            socket.close();
            throw exception;
        }
    }

    private byte[] exchange(Node node, int type, byte[] body, StatusCode expected) throws Exception {
        try (Socket socket = connect(node)) {
            KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(type, 77, body.length));
            socket.getOutputStream().write(body);
            socket.getOutputStream().flush();
            InputStream input = socket.getInputStream();
            KtpHeader response = KtpFrameCodec.readHeader(input);
            assertEquals(type | 0x80, response.type());
            assertEquals(77, response.requestId());
            assertTrue(response.payloadLength() >= 1);
            assertEquals(expected.code(), input.read());
            byte[] bytes = input.readNBytes(response.payloadLength() - 1);
            assertEquals(response.payloadLength() - 1, bytes.length);
            assertEquals(-1, input.read());
            if (expected != StatusCode.OK) {
                assertEquals(0, bytes.length);
            }
            if (type == 5) {
                assertEquals(1, response.payloadLength());
            }
            return bytes;
        }
    }

    private byte[] chunkBody(FileId fileId, int index, byte[] bytes) {
        return ByteBuffer.allocate(36 + bytes.length).put(fileId.toBytes()).putInt(index).put(bytes).array();
    }

    private Manifest prepareSource(Node node, byte[] bytes) throws Exception {
        Path source = temporary.resolve("source.bin");
        Files.write(source, bytes);
        var built = ManifestBuilder.build(source, temporary.resolve("staging"));
        Manifest manifest = built.manifest();
        node.manifests().put(manifest);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                node.chunks().put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        node.commits().commit(manifest.fileId());
        return manifest;
    }

    private byte[] download(Node node, Manifest manifest) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (int index = 0; index < manifest.chunkCount(); index++) {
            byte[] received = exchange(node, 3, chunkBody(manifest.fileId(), index, new byte[0]), StatusCode.OK);
            assertEquals(manifest.expectedChunkSize(index), received.length);
            output.write(received);
        }
        return output.toByteArray();
    }

    @Test
    void transfersBetweenTwoNodesAndRecoversCommittedReplicaAfterRestart() throws Exception {
        byte[] original = new byte[600_000];
        new Random(77).nextBytes(original);
        try (Node source = startNode("source"); Node receiver = startNode("receiver")) {
            Manifest manifest = prepareSource(source, original);
            byte[] json = exchange(source, 1, manifest.fileId().toBytes(), StatusCode.OK);
            assertEquals(manifest, ManifestJsonCodec.decode(json));
            assertArrayEquals(manifest.fileId().toBytes(), exchange(receiver, 4, json, StatusCode.OK));
            exchange(receiver, 1, manifest.fileId().toBytes(), StatusCode.NOT_FOUND);
            exchange(receiver, 6, manifest.fileId().toBytes(), StatusCode.NOT_FOUND);
            for (int index = 0; index < manifest.chunkCount(); index++) {
                byte[] bytes = exchange(source, 3, chunkBody(manifest.fileId(), index, new byte[0]), StatusCode.OK);
                byte[] put = chunkBody(manifest.fileId(), index, bytes);
                exchange(receiver, 5, put, StatusCode.OK);
                exchange(receiver, 5, put, StatusCode.OK);
            }
            exchange(receiver, 3, chunkBody(manifest.fileId(), 0, new byte[0]), StatusCode.NOT_FOUND);
            assertFalse(receiver.commits().isVerifiedComplete(manifest.fileId()));
            assertArrayEquals(manifest.fileId().toBytes(), exchange(receiver, 6,
                    manifest.fileId().toBytes(), StatusCode.OK));
            exchange(receiver, 6, manifest.fileId().toBytes(), StatusCode.OK);
            assertTrue(receiver.commits().isVerifiedComplete(manifest.fileId()));
            assertArrayEquals(original, download(receiver, manifest));
            receiver.close();
            try (Node restarted = startNode("receiver")) {
                assertTrue(restarted.commits().isVerifiedComplete(manifest.fileId()));
                assertEquals(manifest, ManifestJsonCodec.decode(exchange(restarted, 1,
                        manifest.fileId().toBytes(), StatusCode.OK)));
                byte[] recovered = download(restarted, manifest);
                assertArrayEquals(original, recovered);
                Path result = temporary.resolve("recovered.bin");
                Files.write(result, recovered);
                assertEquals(manifest.fileId().hex(), HashUtils.sha256(result));
            }
        }
    }

    @Test
    void disconnectedPutDoesNotPublishPartialChunkAndCanBeRetried() throws Exception {
        byte[] bytes = {1, 2, 3};
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        Manifest manifest = new Manifest(1, new FileId(hash), bytes.length,
                Manifest.CHUNK_SIZE, List.of(hash), "test.bin");
        try (Node receiver = startNode("receiver")) {
            exchange(receiver, 4, ManifestJsonCodec.encode(manifest), StatusCode.OK);
            try (Socket socket = connect(receiver)) {
                byte[] full = chunkBody(manifest.fileId(), 0, bytes);
                KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(5, 77, full.length));
                socket.getOutputStream().write(full, 0, full.length - 1);
                socket.getOutputStream().flush();
                socket.shutdownOutput();
                try {
                    assertEquals(-1, socket.getInputStream().read());
                } catch (SocketException exception) {
                }
            }
            assertThrows(java.nio.file.NoSuchFileException.class,
                    () -> receiver.chunks().readVerified(manifest, 0));
            try (var temporaryFiles = Files.list(receiver.root().resolve("tmp"))) {
                assertEquals(0, temporaryFiles.count());
            }
            exchange(receiver, 5, chunkBody(manifest.fileId(), 0, new byte[] {1, 0, 3}),
                    StatusCode.HASH_MISMATCH);
            exchange(receiver, 5, chunkBody(manifest.fileId(), 0, bytes), StatusCode.OK);
            exchange(receiver, 6, manifest.fileId().toBytes(), StatusCode.OK);
            assertArrayEquals(bytes, download(receiver, manifest));
        }
    }

    @Test
    void emptyFileNeedsManifestAndCommitButNoPutChunk() throws Exception {
        Manifest manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256),
                0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        try (Node receiver = startNode("receiver")) {
            exchange(receiver, 4, ManifestJsonCodec.encode(manifest), StatusCode.OK);
            exchange(receiver, 1, manifest.fileId().toBytes(), StatusCode.NOT_FOUND);
            exchange(receiver, 6, manifest.fileId().toBytes(), StatusCode.OK);
            assertEquals(manifest, ManifestJsonCodec.decode(exchange(receiver, 1,
                    manifest.fileId().toBytes(), StatusCode.OK)));
            exchange(receiver, 3, chunkBody(manifest.fileId(), 0, new byte[0]), StatusCode.BAD_REQUEST);
        }
    }
}
