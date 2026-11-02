package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.NoSuchFileException;
import java.util.Objects;

public final class KtpRequestHandler {
    private static final int GET_MANIFEST = 0x01;
    private static final int GET_CHUNK = 0x03;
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

    private static void respond(OutputStream output, int type, long requestId,
                                StatusCode status, byte[] body) throws IOException {
        KtpFrameCodec.writeHeader(output, new KtpHeader(type, requestId, 1 + body.length));
        output.write(status.code());
        KtpFrameCodec.copyPayload(new ByteArrayInputStream(body), output, body.length);
    }
}
