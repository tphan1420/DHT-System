package kadshare.protocol.udp;


public enum KdpMessageType {
    PING(0x01),
    PONG(0x02),
    FIND_NODE(0x03),
    FIND_NODE_RESP(0x04),
    ERROR(0x7F);

    private final int wireValue;

    KdpMessageType(int wireValue) {
        this.wireValue = wireValue;
    }

    public int wireValue() {
        return wireValue;
    }

    public static KdpMessageType fromWireValue(int v) {
        for (KdpMessageType t : values()) {
            if (t.wireValue == v) {
                return t;
            }
        }

        throw new IllegalArgumentException("unkow KDP message type");
    }
}
