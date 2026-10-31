package kadshare.storage;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import kadshare.model.FileId;
import kadshare.model.Manifest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class ManifestJsonCodec {
    private static final Set<String> FIELDS = Set.of(
            "version", "fileId", "fileSize", "chunkSize", "chunkHashes", "fileName");
    private static final int MAX_CHUNKS = (int) (Manifest.MAX_FILE_SIZE / Manifest.CHUNK_SIZE);
    private static final JsonFactory FACTORY = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .streamReadConstraints(StreamReadConstraints.builder()
                    .maxNestingDepth(2)
                    .maxStringLength(1024)
                    .maxNameLength(32)
                    .maxNumberLength(20)
                    .build())
            .build();

    private ManifestJsonCodec() { }

    public static byte[] encode(Manifest manifest) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (JsonGenerator writer = FACTORY.createGenerator(buffer)) {
            writer.writeStartObject();
            writer.writeNumberField("version", manifest.version());
            writer.writeStringField("fileId", manifest.fileId().hex());
            writer.writeNumberField("fileSize", manifest.fileSize());
            writer.writeNumberField("chunkSize", manifest.chunkSize());
            writer.writeArrayFieldStart("chunkHashes");
            for (String hash : manifest.chunkHashes()) writer.writeString(hash);
            writer.writeEndArray();
            writer.writeStringField("fileName", manifest.fileName());
            writer.writeEndObject();
        }
        byte[] bytes = buffer.toByteArray();
        if (bytes.length > Manifest.MAX_JSON_BYTES) throw invalid("Manifest vượt 512 KiB");
        return bytes;
    }

    public static Manifest decode(byte[] bytes) throws IOException {
        Objects.requireNonNull(bytes, "bytes");
        if (bytes.length == 0 || bytes.length > Manifest.MAX_JSON_BYTES) {
            throw invalid("Độ dài Manifest không hợp lệ");
        }
        String json;
        try {
            json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new IOException("Manifest không phải UTF-8 hợp lệ", e);
        }
        if (json.charAt(0) == '\uFEFF') throw invalid("Manifest không cho phép BOM");
        try (JsonParser parser = FACTORY.createParser(json)) {
            require(parser.nextToken(), JsonToken.START_OBJECT);
            Set<String> seen = new HashSet<>();
            Integer version = null;
            String fileId = null;
            Long fileSize = null;
            Integer chunkSize = null;
            List<String> hashes = null;
            String fileName = null;
            JsonToken token;
            while ((token = parser.nextToken()) != JsonToken.END_OBJECT) {
                require(token, JsonToken.FIELD_NAME);
                String field = parser.currentName();
                if (!FIELDS.contains(field) || !seen.add(field)) {
                    throw invalid("Trường Manifest không hợp lệ hoặc bị trùng");
                }
                parser.nextToken();
                switch (field) {
                    case "version" -> {
                        require(parser.currentToken(), JsonToken.VALUE_NUMBER_INT);
                        version = parser.getIntValue();
                    }
                    case "fileSize" -> {
                        require(parser.currentToken(), JsonToken.VALUE_NUMBER_INT);
                        fileSize = parser.getLongValue();
                    }
                    case "chunkSize" -> {
                        require(parser.currentToken(), JsonToken.VALUE_NUMBER_INT);
                        chunkSize = parser.getIntValue();
                    }
                    case "fileId" -> fileId = readString(parser);
                    case "fileName" -> fileName = readString(parser);
                    case "chunkHashes" -> hashes = readHashes(parser);
                    default -> throw invalid("Trường Manifest không được hỗ trợ");
                }
            }
            if (seen.size() != FIELDS.size()) throw invalid("Manifest thiếu trường bắt buộc");
            if (parser.nextToken() != null) throw invalid("Dữ liệu thừa sau Manifest");
            try {
                return new Manifest(version, new FileId(fileId), fileSize,
                        chunkSize, hashes, fileName);
            } catch (IllegalArgumentException | NullPointerException e) {
                throw new IOException("Metadata Manifest không hợp lệ", e);
            }
        }
    }

    public static Manifest decode(byte[] bytes, FileId expectedId) throws IOException {
        Objects.requireNonNull(expectedId, "expectedId");
        Manifest manifest = decode(bytes);
        if (!expectedId.equals(manifest.fileId())) {
            throw invalid("FileId trong Manifest không khớp ID được yêu cầu");
        }
        return manifest;
    }

    public static Manifest read(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        try (InputStream input = Files.newInputStream(path)) {
            return decode(input.readNBytes(Manifest.MAX_JSON_BYTES + 1));
        }
    }

    public static void writeNew(Path path, Manifest manifest) throws IOException {
        Objects.requireNonNull(path, "path");
        byte[] bytes = encode(manifest);
        OutputStream created = Files.newOutputStream(path, StandardOpenOption.CREATE_NEW);
        try (OutputStream output = created) {
            output.write(bytes);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException cleanupError) {
                e.addSuppressed(cleanupError);
            }
            throw e;
        }
    }

    private static List<String> readHashes(JsonParser parser) throws IOException {
        require(parser.currentToken(), JsonToken.START_ARRAY);
        List<String> hashes = new ArrayList<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (hashes.size() >= MAX_CHUNKS) throw invalid("Quá 4096 hash chunk");
            hashes.add(readString(parser));
        }
        return hashes;
    }

    private static String readString(JsonParser parser) throws IOException {
        require(parser.currentToken(), JsonToken.VALUE_STRING);
        return parser.getText();
    }

    private static void require(JsonToken actual, JsonToken expected) throws IOException {
        if (actual != expected) throw invalid("Sai cấu trúc hoặc kiểu dữ liệu Manifest");
    }

    private static IOException invalid(String message) {
        return new IOException(message);
    }
}
