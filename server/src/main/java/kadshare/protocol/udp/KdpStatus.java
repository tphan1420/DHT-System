package kadshare.protocol.udp;

public enum KdpStatus {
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

    private final int wireValue;

    KdpStatus(int wireValue) {
        this.wireValue = wireValue;
    }

    public int wireValue() {
        return wireValue;
    }

    public static KdpStatus fromWireValue(int wireValue) {
        for (KdpStatus status : values()) {
            if (status.wireValue == wireValue) {
                return status;
            }
        }
        throw new IllegalArgumentException("unknown KDP status");
    }
}
