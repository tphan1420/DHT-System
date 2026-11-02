package kadshare.protocol.tcp;

import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.ManifestJsonCodec;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

public final class ChunkClient {
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public ChunkClient() {
        this(NodeConfig.fromEnvironment());
    }

    public ChunkClient(NodeConfig config) {
        this(Objects.requireNonNull(config, "config").tcpConnectTimeoutMs(), config.tcpReadTimeoutMs());
    }

    ChunkClient(int connectTimeoutMs, int readTimeoutMs) {
        if (connectTimeoutMs < 1 || readTimeoutMs < 1) {
            throw new IllegalArgumentException("KTP timeouts must be positive");
        }
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    public Manifest getManifest(InetSocketAddress peer, FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        try (Socket socket = connect(peer)) {
            long requestId = sendRequest(socket, 0x01, fileId.toBytes(), new byte[0]);
            KtpHeader response = readSuccess(socket, 0x01, requestId);
            int length = response.payloadLength() - 1;
            if (length < 1 || length > Manifest.MAX_JSON_BYTES) {
                throw new IOException("Invalid GET_MANIFEST response length");
            }
            byte[] bytes = new byte[length];
            new DataInputStream(socket.getInputStream()).readFully(bytes);
            return ManifestJsonCodec.decode(bytes, fileId);
        }
    }

    public ChunkStore.PutResult getChunk(InetSocketAddress peer, Manifest manifest,
                                          int index, ChunkStore destination) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        Objects.requireNonNull(destination, "destination");
        int expected = manifest.expectedChunkSize(index);
        byte[] prefix = chunkPrefix(manifest.fileId(), index);
        try (Socket socket = connect(peer)) {
            long requestId = sendRequest(socket, 0x03, prefix, new byte[0]);
            KtpHeader response = readSuccess(socket, 0x03, requestId);
            if (response.payloadLength() != 1 + expected) {
                throw new IOException("Invalid GET_CHUNK response length");
            }
            KtpPayloadInputStream payload = new KtpPayloadInputStream(socket.getInputStream(), expected);
            try {
                return destination.put(manifest, index, payload, expected);
            } catch (IOException exception) {
                if (exception.getSuppressed().length == 0) {
                    if (payload.readFailure() != null) {
                        throw payload.readFailure();
                    }
                    if (exception instanceof ChunkStore.IncomingChunkMismatchException) {
                        throw exception;
                    }
                }
                throw new LocalStorageException(exception);
            }
        }
    }

    public FileId putManifest(InetSocketAddress peer, Manifest manifest) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        byte[] json = ManifestJsonCodec.encode(manifest);
        try (Socket socket = connect(peer)) {
            long requestId = sendRequest(socket, 0x04, new byte[0], json);
            KtpHeader response = readSuccess(socket, 0x04, requestId);
            return readAcknowledgedId(socket, response, manifest.fileId());
        }
    }

    public void putChunk(InetSocketAddress peer, Manifest manifest,
                         int index, ChunkStore source) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        Objects.requireNonNull(source, "source");
        byte[] prefix = chunkPrefix(manifest.fileId(), index);
        byte[] bytes = source.readVerified(manifest, index);
        try (Socket socket = connect(peer)) {
            long requestId = sendRequest(socket, 0x05, prefix, bytes);
            KtpHeader response = readSuccess(socket, 0x05, requestId);
            if (response.payloadLength() != 1) {
                throw new IOException("Invalid PUT_CHUNK response length");
            }
        }
    }

    public FileId commitFile(InetSocketAddress peer, FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        try (Socket socket = connect(peer)) {
            long requestId = sendRequest(socket, 0x06, fileId.toBytes(), new byte[0]);
            KtpHeader response = readSuccess(socket, 0x06, requestId);
            return readAcknowledgedId(socket, response, fileId);
        }
    }

    public static final class LocalStorageException extends IOException {
        private LocalStorageException(IOException cause) {
            super("Could not store downloaded chunk locally", cause);
        }
    }

    private Socket connect(InetSocketAddress peer) throws IOException {
        Objects.requireNonNull(peer, "peer");
        Socket socket = new Socket();
        try {
            socket.connect(peer, connectTimeoutMs);
            socket.setSoTimeout(readTimeoutMs);
            return socket;
        } catch (IOException | RuntimeException | Error exception) {
            try {
                socket.close();
            } catch (IOException cleanupError) {
                exception.addSuppressed(cleanupError);
            }
            throw exception;
        }
    }

    private static byte[] chunkPrefix(FileId fileId, int index) {
        return ByteBuffer.allocate(FileId.BYTE_LENGTH + 4).put(fileId.toBytes()).putInt(index).array();
    }

    private static long sendRequest(Socket socket, int type, byte[] prefix, byte[] body)
            throws IOException {
        long requestId = ThreadLocalRandom.current().nextLong(0x1_0000_0000L);
        OutputStream output = socket.getOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(type, requestId, prefix.length + body.length));
        output.write(prefix);
        KtpFrameCodec.copyPayload(new ByteArrayInputStream(body), output, body.length);
        output.flush();
        return requestId;
    }

    private static KtpHeader readSuccess(Socket socket, int requestType, long requestId)
            throws IOException {
        KtpHeader response = KtpFrameCodec.readHeader(socket.getInputStream());
        if (response.requestId() != requestId
                || (response.type() != (requestType | 0x80) && response.type() != 0xFF)) {
            throw new IOException("KTP response does not match request");
        }
        if (response.payloadLength() < 1) {
            throw new IOException("KTP response is missing status");
        }
        StatusCode status;
        try {
            status = StatusCode.fromCode(new DataInputStream(socket.getInputStream()).readUnsignedByte());
        } catch (IllegalArgumentException exception) {
            throw new IOException("Unknown KTP response status", exception);
        }
        if (status != StatusCode.OK) {
            if (response.payloadLength() != 1) {
                throw new IOException("Invalid KTP error response length");
            }
            throw new KtpRemoteException(status);
        }
        if (response.type() == 0xFF) {
            throw new IOException("KTP ERROR response cannot contain OK");
        }
        return response;
    }

    private static FileId readAcknowledgedId(Socket socket, KtpHeader response, FileId expected)
            throws IOException {
        if (response.payloadLength() != 1 + FileId.BYTE_LENGTH) {
            throw new IOException("Invalid KTP acknowledged ID length");
        }
        byte[] bytes = new byte[FileId.BYTE_LENGTH];
        new DataInputStream(socket.getInputStream()).readFully(bytes);
        FileId actual = FileId.fromBytes(bytes);
        if (!actual.equals(expected)) {
            throw new IOException("KTP acknowledged ID does not match request");
        }
        return actual;
    }
}
