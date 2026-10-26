package kadshare.model;

import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/** Metadata bất biến theo Protocol v1; đúng schema chưa chứng minh nội dung đúng. */
public record Manifest(int version, FileId fileId, long fileSize, int chunkSize,
                       List<String> chunkHashes, String fileName) {
    public static final int VERSION = 1;
    public static final int CHUNK_SIZE = 262144;
    public static final long MAX_FILE_SIZE = 1073741824L;
    public static final int MAX_JSON_BYTES = 524288;

    public Manifest {
        Objects.requireNonNull(fileId, "fileId");
        Objects.requireNonNull(chunkHashes, "chunkHashes");
        Objects.requireNonNull(fileName, "fileName");
        if (version != VERSION) {
            throw new IllegalArgumentException("Manifest version phải là 1");
        }
        if (fileSize < 0 || fileSize > MAX_FILE_SIZE) {
            throw new IllegalArgumentException("fileSize phải từ 0 đến 1 GiB");
        }
        if (chunkSize != CHUNK_SIZE) {
            throw new IllegalArgumentException("chunkSize v1 phải là 262144 byte");
        }
        long expectedCount = (fileSize + CHUNK_SIZE - 1) / CHUNK_SIZE;
        if (chunkHashes.size() != expectedCount) {
            throw new IllegalArgumentException("Số hash không khớp số chunk dự kiến");
        }
        // Sao chép phòng vệ: không giữ danh sách mutable do bên gọi cung cấp.
        chunkHashes = List.copyOf(chunkHashes);
        for (String hash : chunkHashes) {
            if (!hash.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Hash chunk phải là 64 ký tự hex chữ thường");
            }
        }
        if (fileSize == 0 && !fileId.hex().equals(FileId.EMPTY_SHA256)) {
            throw new IllegalArgumentException("File rỗng phải có SHA-256 nội dung rỗng");
        }
        validateFileName(fileName);
    }

    private static void validateFileName(String name) {
        if (name.isEmpty() || name.equals(".") || name.equals("..")
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0
                || name.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Tên file không hợp lệ");
        }
        try {
            // Encoder mặc định REPORT: không âm thầm thay surrogate lỗi thành '?'.
            int byteLength = StandardCharsets.UTF_8.newEncoder()
                    .encode(CharBuffer.wrap(name)).remaining();
            if (byteLength > 255) {
                throw new IllegalArgumentException("Tên file vượt 255 byte UTF-8");
            }
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Tên file chứa Unicode không hợp lệ", e);
        }
    }

    /** Tiện ích nội bộ, không thêm trường chunkCount vào JSON. */
    public int chunkCount() {
        return chunkHashes.size();
    }

    public int expectedChunkSize(int index) {
        if (index < 0 || index >= chunkCount()) {
            throw new IndexOutOfBoundsException("Chunk index không hợp lệ: " + index);
        }
        return (int) Math.min(CHUNK_SIZE, fileSize - (long) index * CHUNK_SIZE);
    }

    /** So sánh metadata kỹ thuật để xử lý idempotency; tên khác không gây xung đột. */
    public boolean sameContentMetadata(Manifest other) {
        return other != null && version == other.version && fileId.equals(other.fileId)
                && fileSize == other.fileSize && chunkSize == other.chunkSize
                && chunkHashes.equals(other.chunkHashes);
    }
}
