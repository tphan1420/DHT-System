package kadshare.storage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;


public final class FileChunker {
    private FileChunker() { }

    
    public static List<Path> split(Path source, Path directory, int chunkSize) throws IOException {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(directory, "directory");
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize phải lớn hơn 0");
        }
        List<Path> chunks = new ArrayList<>();
        try (InputStream input = Files.newInputStream(source)) {
            Files.createDirectory(directory);
            byte[] buffer = new byte[Math.min(chunkSize, 8192)];
            int firstByte;
            while ((firstByte = input.read()) != -1) {
                Path chunk = directory.resolve("chunk-%08d.bin".formatted(chunks.size()));
                try (OutputStream output = Files.newOutputStream(chunk, StandardOpenOption.CREATE_NEW)) {
                    output.write(firstByte);
                    int remaining = chunkSize - 1;
                    while (remaining > 0) {
                        int count = input.read(buffer, 0, Math.min(buffer.length, remaining));
                        if (count == -1) break;
                        output.write(buffer, 0, count);
                        remaining -= count;
                    }
                }
                chunks.add(chunk);
            }
        }
        return List.copyOf(chunks);
    }

   
    public static void merge(List<Path> chunks, Path destination) throws IOException {
        List<Path> ordered = List.copyOf(Objects.requireNonNull(chunks, "chunks"));
        Objects.requireNonNull(destination, "destination");
        OutputStream created = Files.newOutputStream(destination, StandardOpenOption.CREATE_NEW);
        try (OutputStream output = created) {
            for (Path chunk : ordered) Files.copy(chunk, output);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(destination);
            } catch (IOException cleanupError) {
                e.addSuppressed(cleanupError);
            }
            throw e;
        }
    }
}
