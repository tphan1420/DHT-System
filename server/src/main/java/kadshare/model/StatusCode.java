package kadshare.model;

public enum StatusCode {
    OK(0),
    BAD_REQUEST(1),
    NOT_FOUND(2),
    TOO_LARGE(3),
    BUSY(4),
    INTERNAL_ERROR(5),
    HASH_MISMATCH(6),
    UNSUPPORTED_VERSION(7),
    STORAGE_FULL(8),
    CONFLICT(9);

    private final int code;

    StatusCode(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static StatusCode fromCode(int code) {
        for (StatusCode status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        throw new IllegalArgumentException("Unknown status code: " + code);
    }
}