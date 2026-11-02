package kadshare.protocol.tcp;

public record KtpHeader(int type, long requestId, int payloadLength) {
    public static final int MAX_PAYLOAD_LENGTH = 1_048_576;
    public static final long MAX_REQUEST_ID = 0xFFFF_FFFFL;

    public KtpHeader {
        if (type < 0 || type > 255) {
            throw new IllegalArgumentException("KTP type must fit one unsigned byte");
        }
        if (requestId < 0 || requestId > MAX_REQUEST_ID) {
            throw new IllegalArgumentException("KTP request ID must fit four unsigned bytes");
        }
        if (payloadLength < 0 || payloadLength > MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException("KTP payload length exceeds protocol limits");
        }
    }
}
