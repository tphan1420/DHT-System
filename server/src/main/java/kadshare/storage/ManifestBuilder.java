package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Tạo chunk và metadata cục bộ bằng một lượt đọc nguồn, không ghi JSON. */
public final class ManifestBuilder {
    private ManifestBuilder() { }

    /** Kết quả chuẩn bị dữ liệu, chưa phải bản được công bố trong ChunkStore. */
    public record BuildResult(Manifest manifest, List<Path> chunks) {
        public BuildResult {
            Objects.requireNonNull(manifest, "manifest");
            chunks = List.copyOf(chunks);
        }
    }

    /**
     * Nguồn phải là file thường ổn định trong suốt lượt đọc. Thư mục chunk mới,
     * cha đã tồn tại; không ghi đè. Khi lỗi có thể còn dữ liệu chuẩn bị dở,
     * bên gọi không được phục vụ/announce và phải quản lý cleanup qua ChunkStore.
     * Tên chunk hiện là tên tạm cục bộ, không chốt layout kho chính thức.
     */
    public static BuildResult build(Path source, Path directory) throws IOException {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(directory, "directory");
        if (!Files.isRegularFile(source)) {
            throw new IOException("Nguồn phải là file thường: " + source);
        }
        long declaredSize = Files.size(source);
        if (declaredSize > Manifest.MAX_FILE_SIZE) {
            throw new IllegalArgumentException("File vượt giới hạn 1 GiB");
        }
        String name = source.getFileName().toString();
        // Tái sử dụng validation tên của model trước khi tạo dữ liệu trên đĩa.
        new Manifest(Manifest.VERSION, new FileId(FileId.EMPTY_SHA256), 0,
                Manifest.CHUNK_SIZE, List.of(), name);

        List<Path> chunks = new ArrayList<>();
        List<String> hashes = new ArrayList<>();
        MessageDigest wholeDigest = newSha256();
        long totalBytes = 0;
        try (InputStream input = new BufferedInputStream(Files.newInputStream(source))) {
            Files.createDirectory(directory);
            byte[] buffer = new byte[8192];
            int firstByte;
            while ((firstByte = input.read()) != -1) {
                if (totalBytes >= Manifest.MAX_FILE_SIZE) {
                    throw new IOException("Nguồn đã tăng vượt giới hạn 1 GiB trong lúc đọc");
                }
                Path chunk = directory.resolve("chunk-%08d.bin".formatted(chunks.size()));
                MessageDigest chunkDigest = newSha256();
                try (OutputStream output = Files.newOutputStream(chunk, StandardOpenOption.CREATE_NEW)) {
                    output.write(firstByte);
                    chunkDigest.update((byte) firstByte);
                    wholeDigest.update((byte) firstByte);
                    totalBytes++;
                    int remaining = Manifest.CHUNK_SIZE - 1;
                    while (remaining > 0) {
                        int count = input.read(buffer, 0, Math.min(buffer.length, remaining));
                        if (count == -1) break;
                        if (totalBytes + count > Manifest.MAX_FILE_SIZE) {
                            throw new IOException("Nguồn đã tăng vượt giới hạn 1 GiB trong lúc đọc");
                        }
                        output.write(buffer, 0, count);
                        chunkDigest.update(buffer, 0, count);
                        wholeDigest.update(buffer, 0, count);
                        totalBytes += count;
                        remaining -= count;
                    }
                }
                chunks.add(chunk);
                hashes.add(HexFormat.of().formatHex(chunkDigest.digest()));
            }
        }
        if (totalBytes != declaredSize || Files.size(source) != declaredSize) {
            throw new IOException("Kích thước file nguồn đã thay đổi trong lúc đọc");
        }
        Manifest manifest = new Manifest(Manifest.VERSION,
                FileId.fromBytes(wholeDigest.digest()), totalBytes,
                Manifest.CHUNK_SIZE, hashes, name);
        return new BuildResult(manifest, chunks);
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK phải hỗ trợ SHA-256", e);
        }
    }
}
