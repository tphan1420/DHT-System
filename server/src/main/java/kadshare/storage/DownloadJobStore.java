package kadshare.storage;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import kadshare.model.FileId;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public final class DownloadJobStore {
    private static final int MAX_BYTES = 4096;
    private static final JsonFactory JSON = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .streamReadConstraints(StreamReadConstraints.builder()
                    .maxNestingDepth(1).maxNameLength(32).maxStringLength(128).maxNumberLength(20).build())
            .build();
    private final Path directory;

    public DownloadJobStore(Path dataDirectory) throws IOException {
        directory = Objects.requireNonNull(dataDirectory, "dataDirectory").toAbsolutePath().normalize()
                .resolve("jobs").resolve("downloads");
        Files.createDirectories(directory);
    }

    public void create(Entry entry) throws IOException {
        Objects.requireNonNull(entry, "entry");
        Path target = path(entry.jobId());
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Download job already exists");
        }
        write(entry);
    }

    public void update(Entry entry) throws IOException {
        Objects.requireNonNull(entry, "entry");
        Entry previous = read(path(entry.jobId()));
        if (!previous.fileId().equals(entry.fileId()) || previous.generation() != entry.generation()
                || !previous.createdAt().equals(entry.createdAt())) {
            throw new IOException("Download job identity changed");
        }
        write(entry);
    }

    public LoadResult load() throws IOException {
        List<Entry> entries = new ArrayList<>();
        List<String> ignored = new ArrayList<>();
        try (var files = Files.newDirectoryStream(directory)) {
            for (Path file : files) {
                String name = file.getFileName().toString();
                if (!name.endsWith(".json")) continue;
                try {
                    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                        throw new IOException("Not a regular job file");
                    }
                    UUID id = canonicalUuid(name.substring(0, name.length() - 5));
                    Entry entry = read(file);
                    if (!entry.jobId().equals(id)) throw new IOException("Job ID does not match filename");
                    entries.add(entry);
                } catch (IOException | IllegalArgumentException exception) {
                    ignored.add(name);
                }
            }
        } catch (DirectoryIteratorException exception) {
            throw exception.getCause();
        }
        return new LoadResult(entries, ignored);
    }

    private Path path(UUID id) {
        return directory.resolve(id + ".json");
    }

    private void write(Entry entry) throws IOException {
        byte[] bytes = encode(entry);
        Path temporary = null;
        Throwable failure = null;
        try {
            temporary = Files.createTempFile(directory, "download-", ".part");
            Files.write(temporary, bytes);
            Files.move(temporary, path(entry.jobId()),
                    StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException exception) {
            IOException translated = StorageFullException.translate(exception);
            failure = translated;
            throw translated;
        } catch (RuntimeException | Error exception) {
            failure = exception;
            throw exception;
        } finally {
            if (temporary != null) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException exception) {
                    if (failure != null) failure.addSuppressed(exception);
                    else throw exception;
                }
            }
        }
    }

    private static byte[] encode(Entry entry) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var writer = JSON.createGenerator(bytes)) {
            writer.writeStartObject();
            writer.writeNumberField("version", 1);
            writer.writeStringField("kind", "DOWNLOAD");
            writer.writeStringField("jobId", entry.jobId().toString());
            writer.writeStringField("fileId", entry.fileId().hex());
            writer.writeNumberField("generation", entry.generation());
            writer.writeStringField("createdAt", entry.createdAt().toString());
            writer.writeStringField("outcome", entry.outcome().name());
            writer.writeEndObject();
        }
        return bytes.toByteArray();
    }

    private static Entry read(Path path) throws IOException {
        byte[] bytes;
        try (var input = Files.newInputStream(path)) {
            bytes = input.readNBytes(MAX_BYTES + 1);
        }
        if (bytes.length > MAX_BYTES) throw new IOException("Download job metadata too large");
        String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        UUID id = null;
        FileId fileId = null;
        Long generation = null;
        Instant createdAt = null;
        Outcome outcome = null;
        Set<String> seen = new HashSet<>();
        try (var parser = JSON.createParser(json)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) throw new IOException("Expected job object");
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) throw new IOException("Expected job field");
                String field = parser.currentName();
                if (!seen.add(field)) throw new IOException("Duplicate job field");
                JsonToken value = parser.nextToken();
                if (field.equals("version") || field.equals("generation")) {
                    if (value != JsonToken.VALUE_NUMBER_INT) throw new IOException("Expected integer");
                } else if (value != JsonToken.VALUE_STRING) throw new IOException("Expected string");
                switch (field) {
                    case "version" -> { if (parser.getIntValue() != 1) throw new IOException("Unsupported job version"); }
                    case "kind" -> { if (!parser.getText().equals("DOWNLOAD")) throw new IOException("Not a download job"); }
                    case "jobId" -> id = canonicalUuid(parser.getText());
                    case "fileId" -> fileId = new FileId(parser.getText());
                    case "generation" -> generation = parser.getLongValue();
                    case "createdAt" -> createdAt = Instant.parse(parser.getText());
                    case "outcome" -> outcome = Outcome.valueOf(parser.getText());
                    default -> throw new IOException("Unknown job field");
                }
            }
            if (seen.size() != 7 || id == null || fileId == null || generation == null
                    || createdAt == null || outcome == null || parser.nextToken() != null) {
                throw new IOException("Incomplete job metadata");
            }
            return new Entry(id, fileId, generation, createdAt, outcome);
        } catch (IllegalArgumentException | java.time.DateTimeException exception) {
            throw new IOException("Invalid job metadata", exception);
        }
    }

    private static UUID canonicalUuid(String value) {
        UUID id = UUID.fromString(value);
        if (!id.toString().equals(value)) throw new IllegalArgumentException("Invalid UUID");
        return id;
    }

    public enum Outcome { PENDING, COMPLETE, FAILED, CANCELLED, INVALID_MANIFEST, INTEGRITY_FAILED }

    public record Entry(UUID jobId, FileId fileId, long generation, Instant createdAt, Outcome outcome) {
        public Entry {
            Objects.requireNonNull(jobId, "jobId");
            Objects.requireNonNull(fileId, "fileId");
            Objects.requireNonNull(createdAt, "createdAt");
            Objects.requireNonNull(outcome, "outcome");
            if (generation < 1) throw new IllegalArgumentException("Generation must be positive");
        }

        public Entry withOutcome(Outcome next) {
            return new Entry(jobId, fileId, generation, createdAt, next);
        }
    }

    public record LoadResult(List<Entry> entries, List<String> ignoredFiles) {
        public LoadResult {
            entries = List.copyOf(entries);
            ignoredFiles = List.copyOf(ignoredFiles);
        }
    }
}
