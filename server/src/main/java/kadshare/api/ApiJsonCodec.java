package kadshare.api;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import kadshare.model.FileId;
import kadshare.transfer.JobRegistry;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

final class ApiJsonCodec {
    static final int MAX_METADATA_BYTES = 16 * 1024;
    private static final JsonFactory JSON = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .streamReadConstraints(StreamReadConstraints.builder()
                    .maxNestingDepth(2).maxStringLength(128).maxNameLength(32).build())
            .build();

    private ApiJsonCodec() {
    }

    static FileId downloadRequest(byte[] bytes) throws IOException {
        if (bytes.length > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Metadata too large");
        }
        String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        try (var parser = JSON.createParser(json)) {
            if (parser.nextToken() != JsonToken.START_OBJECT
                    || parser.nextToken() != JsonToken.FIELD_NAME
                    || !"fileId".equals(parser.currentName())
                    || parser.nextToken() != JsonToken.VALUE_STRING) {
                throw new IllegalArgumentException("Expected one fileId string");
            }
            FileId id = new FileId(parser.getText());
            if (parser.nextToken() != JsonToken.END_OBJECT || parser.nextToken() != null) {
                throw new IllegalArgumentException("Unexpected JSON fields or trailing data");
            }
            return id;
        }
    }

    static byte[] job(JobRegistry.Snapshot job) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JsonGenerator writer = JSON.createGenerator(bytes)) {
            writer.writeStartObject();
            writer.writeStringField("jobId", job.jobId().toString());
            writer.writeStringField("kind", "DOWNLOAD");
            writer.writeStringField("fileId", job.fileId().hex());
            writer.writeStringField("state", job.state().name());
            if (job.fileSize() == null) writer.writeNullField("fileSize");
            else writer.writeNumberField("fileSize", job.fileSize());
            writer.writeNumberField("verifiedBytes", job.verifiedBytes());
            writer.writeNumberField("chunksDone", job.chunksDone());
            if (job.chunksTotal() == null) writer.writeNullField("chunksTotal");
            else writer.writeNumberField("chunksTotal", job.chunksTotal());
            writer.writeStringField("createdAt", job.createdAt().toString());
            writer.writeStringField("updatedAt", job.updatedAt().toString());
            if (job.error() == null) {
                writer.writeNullField("error");
            } else {
                writer.writeObjectFieldStart("error");
                writer.writeStringField("code", job.error().code());
                writer.writeStringField("message", job.error().message());
                writer.writeEndObject();
            }
            writer.writeEndObject();
        }
        return bytes.toByteArray();
    }

    static byte[] error(int status, String code, String message) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var writer = JSON.createGenerator(bytes)) {
            writer.writeStartObject();
            writer.writeNumberField("status", status);
            writer.writeStringField("error", code);
            writer.writeStringField("message", message);
            writer.writeEndObject();
        }
        return bytes.toByteArray();
    }
}
