package kadshare.model;

import java.util.HexFormat;
import java.util.Objects;

/** Định danh theo SHA-256 nội dung file, không phụ thuộc tên hay Manifest. */
public record FileId(String hex) {
    public static final int BYTE_LENGTH = 32;
    public static final String EMPTY_SHA256 =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    public FileId {
        Objects.requireNonNull(hex, "hex");
        if (!hex.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("FileId phải là 64 ký tự hex chữ thường");
        } 
    }

    /** Nhận 32 byte hash, KHÔNG phải nội dung file và không băm lại hash. */
    public static FileId fromBytes(byte[] hash) {
        Objects.requireNonNull(hash, "hash");
        if (hash.length != BYTE_LENGTH) {
            throw new IllegalArgumentException("FileId nhị phân phải dài 32 byte");
        }
        return new FileId(HexFormat.of().formatHex(hash));
    }

    /** Mỗi lần trả một mảng mới để bên gọi không sửa được ID đang lưu. */
    public byte[] toBytes() {
        return HexFormat.of().parseHex(hex);
    }

    @Override
    public String toString() {
        return hex;
    }
}
