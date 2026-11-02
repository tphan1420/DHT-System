package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileVerifier;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.NoSuchFileException;
import java.net.SocketTimeoutException;
import java.util.Objects;

public final class KtpRequestHandler {
    private static final int GET_MANIFEST = 0x01;
    private static final int GET_CHUNK = 0x03;
    private static final int PUT_MANIFEST = 0x04;
    private static final int PUT_CHUNK = 0x05;
    private static final int COMMIT_FILE = 0x06;
    private static final int ERROR = 0xFF;
    private final ManifestStore manifests;
    private final ChunkStore chunks;
    private final FileCommitService commits;

    public KtpRequestHandler(ManifestStore manifests, ChunkStore chunks, FileCommitService commits) {
        this.manifests = Objects.requireNonNull(manifests, "manifests");
        this.chunks = Objects.requireNonNull(chunks, "chunks");
        this.commits = Objects.requireNonNull(commits, "commits");
    }

    public void handle(InputStream input, OutputStream output) throws IOException {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(output, "output");
        KtpHeader request = KtpFrameCodec.readHeader(input);
        if (request.type() == COMMIT_FILE) {
            commitFile(input, output, request);
            return;
        }
        if (request.type() == PUT_CHUNK) {
            putChunk(input, output, request);
            return;
        }
        if (request.type() == PUT_MANIFEST) {
            putManifest(input, output, request);
            return;
        }
        get(input, output, request);
    }

    private void get(InputStream input, OutputStream output, KtpHeader request) throws IOException {
        if (request.type() != GET_MANIFEST && request.type() != GET_CHUNK) {
            KtpFrameCodec.copyPayload(input, OutputStream.nullOutputStream(), request.payloadLength());
            respond(output, ERROR, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        int responseType = request.type() | 0x80;
        int expectedLength = request.type() == GET_CHUNK ? FileId.BYTE_LENGTH + 4 : FileId.BYTE_LENGTH;
        if (request.payloadLength() != expectedLength) {
            KtpFrameCodec.copyPayload(input, OutputStream.nullOutputStream(), request.payloadLength());
            respond(output, responseType, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        DataInputStream bodyInput = new DataInputStream(input);
        byte[] idBytes = new byte[FileId.BYTE_LENGTH];
        bodyInput.readFully(idBytes);
        FileId fileId = FileId.fromBytes(idBytes);
        long index = request.type() == GET_CHUNK ? Integer.toUnsignedLong(bodyInput.readInt()) : 0;
        if (request.type() == GET_CHUNK && index >= Manifest.MAX_FILE_SIZE / Manifest.CHUNK_SIZE) {
            respond(output, responseType, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        if (!commits.isVerifiedComplete(fileId)) {
            respond(output, responseType, request.requestId(), StatusCode.NOT_FOUND, new byte[0]);
            return;
        }
        StatusCode status;
        byte[] body;
        try {
            Manifest manifest = manifests.get(fileId);
            if (request.type() == GET_CHUNK) {
                if (index >= manifest.chunkCount()) {
                    body = new byte[0];
                    status = StatusCode.BAD_REQUEST;
                } else {
                    body = chunks.readVerified(manifest, (int) index);
                    status = StatusCode.OK;
                }
            } else {
                body = ManifestJsonCodec.encode(manifest);
                status = StatusCode.OK;
            }
        } catch (NoSuchFileException exception) {
            body = new byte[0];
            status = StatusCode.NOT_FOUND;
        } catch (ChunkStore.CorruptChunkException exception) {
            body = new byte[0];
            status = StatusCode.HASH_MISMATCH;
        } catch (IOException | IllegalArgumentException exception) {
            body = new byte[0];
            status = StatusCode.INTERNAL_ERROR;
        }
        respond(output, responseType, request.requestId(), status, body);
    }

    private void putManifest(InputStream input, OutputStream output, KtpHeader request)
            throws IOException {
        int responseType = request.type() | 0x80;
        if (request.payloadLength() == 0 || request.payloadLength() > Manifest.MAX_JSON_BYTES) {
            KtpFrameCodec.copyPayload(input, OutputStream.nullOutputStream(), request.payloadLength());
            StatusCode status = request.payloadLength() == 0
                    ? StatusCode.BAD_REQUEST : StatusCode.TOO_LARGE;
            respond(output, responseType, request.requestId(), status, new byte[0]);
            return;
        }
        byte[] bytes = new byte[request.payloadLength()];
        new DataInputStream(input).readFully(bytes);
        Manifest manifest;
        try {
            manifest = ManifestJsonCodec.decode(bytes);
        } catch (IOException | IllegalArgumentException exception) {
            respond(output, responseType, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        StatusCode status;
        byte[] body;
        try {
            ManifestStore.PutResult result = manifests.put(manifest);
            status = result == ManifestStore.PutResult.CONFLICT ? StatusCode.CONFLICT : StatusCode.OK;
            body = status == StatusCode.OK ? manifest.fileId().toBytes() : new byte[0];
        } catch (IOException exception) {
            status = StatusCode.INTERNAL_ERROR;
            body = new byte[0];
        }
        respond(output, responseType, request.requestId(), status, body);
    }

    private void putChunk(InputStream input, OutputStream output, KtpHeader request)
            throws IOException {
        int responseType = request.type() | 0x80;
        int prefixLength = FileId.BYTE_LENGTH + 4;
        if (request.payloadLength() < prefixLength
                || request.payloadLength() > prefixLength + Manifest.CHUNK_SIZE) {
            KtpFrameCodec.copyPayload(input, OutputStream.nullOutputStream(), request.payloadLength());
            StatusCode status = request.payloadLength() < prefixLength
                    ? StatusCode.BAD_REQUEST : StatusCode.TOO_LARGE;
            respond(output, responseType, request.requestId(), status, new byte[0]);
            return;
        }
        DataInputStream prefix = new DataInputStream(input);
        byte[] idBytes = new byte[FileId.BYTE_LENGTH];
        prefix.readFully(idBytes);
        FileId fileId = FileId.fromBytes(idBytes);
        long index = Integer.toUnsignedLong(prefix.readInt());
        int declaredLength = request.payloadLength() - prefixLength;
        KtpPayloadInputStream payload = new KtpPayloadInputStream(input, declaredLength);
        Manifest manifest;
        try {
            manifest = manifests.get(fileId);
        } catch (NoSuchFileException exception) {
            payload.discard();
            respond(output, responseType, request.requestId(), StatusCode.NOT_FOUND, new byte[0]);
            return;
        } catch (IOException exception) {
            payload.discard();
            respond(output, responseType, request.requestId(), StatusCode.INTERNAL_ERROR, new byte[0]);
            return;
        }
        if (index >= manifest.chunkCount()
                || declaredLength != manifest.expectedChunkSize((int) index)) {
            payload.discard();
            respond(output, responseType, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        StatusCode status;
        try {
            chunks.put(manifest, (int) index, payload, declaredLength);
            status = StatusCode.OK;
        } catch (EOFException | SocketTimeoutException exception) {
            throw exception;
        } catch (ChunkStore.CorruptChunkException exception) {
            status = StatusCode.HASH_MISMATCH;
        } catch (IOException exception) {
            status = StatusCode.INTERNAL_ERROR;
        }
        payload.discard();
        respond(output, responseType, request.requestId(), status, new byte[0]);
    }

    private void commitFile(InputStream input, OutputStream output, KtpHeader request)
            throws IOException {
        int responseType = request.type() | 0x80;
        if (request.payloadLength() != FileId.BYTE_LENGTH) {
            KtpFrameCodec.copyPayload(input, OutputStream.nullOutputStream(), request.payloadLength());
            respond(output, responseType, request.requestId(), StatusCode.BAD_REQUEST, new byte[0]);
            return;
        }
        byte[] idBytes = new byte[FileId.BYTE_LENGTH];
        new DataInputStream(input).readFully(idBytes);
        FileId fileId = FileId.fromBytes(idBytes);
        StatusCode status;
        byte[] body;
        try {
            commits.commit(fileId);
            status = StatusCode.OK;
            body = fileId.toBytes();
        } catch (FileCommitService.CommitInProgressException exception) {
            status = StatusCode.BUSY;
            body = new byte[0];
        } catch (NoSuchFileException exception) {
            status = StatusCode.NOT_FOUND;
            body = new byte[0];
        } catch (ChunkStore.CorruptChunkException | FileVerifier.FileHashMismatchException exception) {
            status = StatusCode.HASH_MISMATCH;
            body = new byte[0];
        } catch (IOException | IllegalArgumentException exception) {
            status = StatusCode.INTERNAL_ERROR;
            body = new byte[0];
        }
        respond(output, responseType, request.requestId(), status, body);
    }

    private static void respond(OutputStream output, int type, long requestId,
                                StatusCode status, byte[] body) throws IOException {
        KtpFrameCodec.writeHeader(output, new KtpHeader(type, requestId, 1 + body.length));
        output.write(status.code());
        KtpFrameCodec.copyPayload(new ByteArrayInputStream(body), output, body.length);
    }
}
