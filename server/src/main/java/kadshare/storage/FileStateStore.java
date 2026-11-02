package kadshare.storage;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import kadshare.model.FileId;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Objects;

public final class FileStateStore {
    public enum State { INCOMPLETE, VERIFIED_COMPLETE }

    private static final JsonFactory FACTORY = new JsonFactory();
    private final Path filesDirectory;
    private final Path temporaryDirectory;

    public FileStateStore(Path dataDirectory) throws IOException {
        Path root = Objects.requireNonNull(dataDirectory, "dataDirectory")
                .toAbsolutePath().normalize();
        filesDirectory = root.resolve("files");
        temporaryDirectory = root.resolve("tmp");
        Files.createDirectories(temporaryDirectory);
    }

    public void write(FileId fileId, State state) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        Objects.requireNonNull(state, "state");
        byte[] bytes = encode(fileId, state);
        Path target = filesDirectory.resolve(fileId.hex()).resolve("state.json");
        try {
            Path temporary = Files.createTempFile(temporaryDirectory, "state-", ".part");
            Throwable failure = null;
            try {
                Files.write(temporary, bytes);
                Files.createDirectories(target.getParent());
                Files.move(temporary, target,
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException | RuntimeException | Error exception) {
                failure = exception;
                throw exception;
            } finally {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException cleanupError) {
                    if (failure != null) {
                        failure.addSuppressed(cleanupError);
                    } else {
                        throw cleanupError;
                    }
                }
            }
        } catch (IOException exception) {
            throw StorageFullException.translate(exception);
        }
    }

    private static byte[] encode(FileId fileId, State state) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (JsonGenerator writer = FACTORY.createGenerator(buffer)) {
            writer.writeStartObject();
            writer.writeNumberField("version", 1);
            writer.writeStringField("fileId", fileId.hex());
            writer.writeStringField("state", state.name());
            writer.writeEndObject();
        }
        return buffer.toByteArray();
    }
}
