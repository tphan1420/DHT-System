package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.ManifestJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ChunkClientTest {
    @Test
    void usesReadTimeoutFromNodeConfigAndClosesSocket() throws Exception {
        var config = new kadshare.config.NodeConfig(kadshare.config.NodeConfig.NodeMode.CREATE,
                "127.0.0.1", 4000, 4001, "127.0.0.1", 8080, "", 20, 86400,
                2000, 1, 256, 3, 30000, temporary, 300, 100, 64);
        try (FakePeer peer = new FakePeer((socket, request) -> {
            assertEquals(-1, socket.getInputStream().read());
        })) {
            assertThrows(SocketTimeoutException.class,
                    () -> new ChunkClient(config).getManifest(peer.address(), emptyId));
        }
    }

    @TempDir Path temporary;
    private final FileId emptyId = new FileId(FileId.EMPTY_SHA256);
    private final ChunkClient client = new ChunkClient(1000, 1000);

    @FunctionalInterface
    private interface Responder {
        void respond(Socket socket, KtpHeader request) throws Exception;
    }

    private static final class FakePeer implements AutoCloseable {
        private final ServerSocket server;
        private final FutureTask<Void> task;
        private final Thread worker;

        FakePeer(Responder responder) throws Exception {
            server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            server.setSoTimeout(2000);
            task = new FutureTask<>(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(2000);
                    KtpHeader request = KtpFrameCodec.readHeader(socket.getInputStream());
                    byte[] body = socket.getInputStream().readNBytes(request.payloadLength());
                    assertEquals(request.payloadLength(), body.length);
                    responder.respond(socket, request);
                }
                return null;
            });
            worker = Thread.ofVirtual().start(task);
        }

        InetSocketAddress address() {
            return new InetSocketAddress(server.getInetAddress(), server.getLocalPort());
        }

        @Override
        public void close() throws Exception {
            try {
                task.get(3, TimeUnit.SECONDS);
            } finally {
                server.close();
                worker.join(3000);
                assertFalse(worker.isAlive());
            }
        }
    }

    private static void reply(Socket socket, int type, long requestId, int declaredLength, byte[] bytes)
            throws Exception {
        byte[] header = ByteBuffer.allocate(12).put((byte) 'K').put((byte) 'T').put((byte) 1)
                .put((byte) type).putInt((int) requestId).putInt(declaredLength).array();
        socket.getOutputStream().write(header);
        socket.getOutputStream().write(bytes);
        socket.getOutputStream().flush();
    }

    private Manifest oneChunk(byte[] bytes) throws Exception {
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        return new Manifest(1, new FileId(hash), bytes.length, Manifest.CHUNK_SIZE,
                List.of(hash), "test.bin");
    }

    @Test
    void rejectsMismatchedRequestIdAndClosesConnection() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) -> {
            reply(socket, 0x81, request.requestId() ^ 1, 1, new byte[] {0});
            assertEquals(-1, socket.getInputStream().read());
        })) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void rejectsWrongResponseType() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 1, new byte[] {0}))) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8, 9})
    void preservesRemoteErrorStatus(int status) throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), 1, new byte[] {(byte) status}))) {
            KtpRemoteException exception = assertThrows(KtpRemoteException.class,
                    () -> client.getManifest(peer.address(), emptyId));
            assertEquals(StatusCode.fromCode(status), exception.status());
        }
    }

    @Test
    void acceptsErrorFrameOnlyWithErrorStatusAndExactLength() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0xFF, request.requestId(), 1, new byte[] {1}))) {
            assertEquals(StatusCode.BAD_REQUEST, assertThrows(KtpRemoteException.class,
                    () -> client.getManifest(peer.address(), emptyId)).status());
        }
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0xFF, request.requestId(), 1, new byte[] {0}))) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void rejectsErrorWithExtraBodyAndUnknownStatus() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), 2, new byte[] {2, 99}))) {
            assertFalse(assertThrows(IOException.class,
                    () -> client.getManifest(peer.address(), emptyId)) instanceof KtpRemoteException);
        }
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), 1, new byte[] {(byte) 255}))) {
            assertFalse(assertThrows(IOException.class,
                    () -> client.getManifest(peer.address(), emptyId)) instanceof KtpRemoteException);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 524_290, 1_048_577})
    void rejectsMissingStatusOrOversizedResponseBeforeAllocatingJson(int length) throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), length, length == 0 ? new byte[0] : new byte[] {0}))) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void rejectsManifestWhoseIdDoesNotMatchRequest() throws Exception {
        Manifest wrong = oneChunk(new byte[] {1, 2, 3});
        byte[] json = ManifestJsonCodec.encode(wrong);
        byte[] body = new byte[1 + json.length];
        System.arraycopy(json, 0, body, 1, json.length);
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), body.length, body))) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void rejectsMalformedManifestJson() throws Exception {
        byte[] bytes = "0{}".getBytes(StandardCharsets.UTF_8);
        bytes[0] = 0;
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), bytes.length, bytes))) {
            assertThrows(IOException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void truncatedResponseFailsWithoutSuccess() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) -> {
            socket.getOutputStream().write(new byte[] {'K', 'T'});
            socket.getOutputStream().flush();
        })) {
            assertThrows(EOFException.class, () -> client.getManifest(peer.address(), emptyId));
        }
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x81, request.requestId(), 3, new byte[] {0, '{'}))) {
            assertThrows(EOFException.class, () -> client.getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void readTimeoutClosesClientSocket() throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) -> {
            assertEquals(-1, socket.getInputStream().read());
        })) {
            assertThrows(SocketTimeoutException.class,
                    () -> new ChunkClient(1000, 100).getManifest(peer.address(), emptyId));
        }
    }

    @Test
    void wrongChunkLengthDoesNotPublish() throws Exception {
        Manifest manifest = oneChunk(new byte[] {1, 2, 3});
        ChunkStore destination = new ChunkStore(temporary);
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 5, new byte[] {0}))) {
            assertThrows(IOException.class,
                    () -> client.getChunk(peer.address(), manifest, 0, destination));
        }
        assertFalse(Files.exists(temporary.resolve("files")));
    }

    @Test
    void corruptOrTruncatedChunkIsNotPublishedAndTemporaryIsCleaned() throws Exception {
        Manifest manifest = oneChunk(new byte[] {1, 2, 3});
        ChunkStore destination = new ChunkStore(temporary);
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 4, new byte[] {0, 1, 0, 3}))) {
            assertThrows(ChunkStore.CorruptChunkException.class,
                    () -> client.getChunk(peer.address(), manifest, 0, destination));
        }
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 4, new byte[] {0, 1, 2}))) {
            assertThrows(EOFException.class,
                    () -> client.getChunk(peer.address(), manifest, 0, destination));
        }
        assertFalse(Files.exists(temporary.resolve("files")));
        try (var files = Files.list(temporary.resolve("tmp"))) {
            assertEquals(0, files.count());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {4, 6})
    void rejectsAcknowledgementWithWrongFileId(int type) throws Exception {
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, type | 0x80, request.requestId(), 33, new byte[33]))) {
            if (type == 4) {
                Manifest empty = new Manifest(1, emptyId, 0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
                assertThrows(IOException.class, () -> client.putManifest(peer.address(), empty));
            } else {
                assertThrows(IOException.class, () -> client.commitFile(peer.address(), emptyId));
            }
        }
    }

    @Test
    void rejectsPutChunkSuccessWithExtraBody() throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = oneChunk(bytes);
        ChunkStore source = new ChunkStore(temporary);
        source.put(manifest, 0, new java.io.ByteArrayInputStream(bytes), bytes.length);
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x85, request.requestId(), 2, new byte[] {0, 99}))) {
            assertThrows(IOException.class, () -> client.putChunk(peer.address(), manifest, 0, source));
        }
    }

    @Test
    void distinguishesLocalWriteFailureFromPeerFailure() throws Exception {
        Manifest manifest = oneChunk(new byte[] {1, 2, 3});
        ChunkStore destination = new ChunkStore(temporary);
        Files.delete(temporary.resolve("tmp"));
        Files.writeString(temporary.resolve("tmp"), "blocker");
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 4, new byte[] {0, 1, 2, 3}))) {
            assertThrows(ChunkClient.LocalStorageException.class,
                    () -> client.getChunk(peer.address(), manifest, 0, destination));
        }
    }

    @Test
    void existingCorruptDestinationIsLocalFailureAndIsNotOverwritten() throws Exception {
        byte[] bytes = {1, 2, 3};
        Manifest manifest = oneChunk(bytes);
        ChunkStore destination = new ChunkStore(temporary);
        destination.put(manifest, 0, new java.io.ByteArrayInputStream(bytes), bytes.length);
        Path target = temporary.resolve("files").resolve(manifest.fileId().hex())
                .resolve("chunks/00000000.chunk");
        byte[] corrupt = {1, 0, 3};
        Files.write(target, corrupt);
        try (FakePeer peer = new FakePeer((socket, request) ->
                reply(socket, 0x83, request.requestId(), 4, new byte[] {0, 1, 2, 3}))) {
            ChunkClient.LocalStorageException exception = assertThrows(ChunkClient.LocalStorageException.class,
                    () -> client.getChunk(peer.address(), manifest, 0, destination));
            assertInstanceOf(ChunkStore.CorruptChunkException.class, exception.getCause());
        }
        assertArrayEquals(corrupt, Files.readAllBytes(target));
        try (var files = Files.list(temporary.resolve("tmp"))) {
            assertEquals(0, files.count());
        }
    }

    @Test
    void refusesInvalidLocalArgumentsAndCorruptSourceBeforeConnecting() throws Exception {
        Manifest manifest = oneChunk(new byte[] {1, 2, 3});
        ChunkStore source = new ChunkStore(temporary);
        source.put(manifest, 0, new java.io.ByteArrayInputStream(new byte[] {1, 2, 3}), 3);
        Files.write(temporary.resolve("files").resolve(manifest.fileId().hex())
                .resolve("chunks/00000000.chunk"), new byte[] {1, 0, 3});
        try (ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            listening.setSoTimeout(100);
            InetSocketAddress peer = new InetSocketAddress(listening.getInetAddress(), listening.getLocalPort());
            assertThrows(IndexOutOfBoundsException.class, () -> client.getChunk(peer, manifest, -1, source));
            assertThrows(ChunkStore.CorruptChunkException.class, () -> client.putChunk(peer, manifest, 0, source));
            assertThrows(SocketTimeoutException.class, listening::accept);
        }
        assertThrows(IllegalArgumentException.class, () -> new ChunkClient(0, 100));
        assertThrows(IllegalArgumentException.class, () -> new ChunkClient(100, 0));
        assertThrows(IllegalArgumentException.class, () -> new KtpRemoteException(StatusCode.OK));
    }
}
