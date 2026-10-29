package kadshare.protocol.udp;

import java.nio.ByteBuffer;
import java.util.Objects;

import kadshare.model.NodeId;

/** Codec for STORE and STORE_RESP payloads defined by KDP/1. */
public final class StorePayloadCodec {
    public static final int REQUEST_LENGTH = NodeId.LENGTH_BYTES + Short.BYTES + Integer.BYTES;
    public static final int SUCCESS_RESPONSE_LENGTH = 1 + Integer.BYTES;

    private StorePayloadCodec() {
    }

    public static byte[] encodeRequest(NodeId key, int tcpPort, int requestedTtlSeconds) {
        Objects.requireNonNull(key, "key must not be null");
        validatePort(tcpPort);
        validateTtl(requestedTtlSeconds);
        return ByteBuffer.allocate(REQUEST_LENGTH)
                .put(key.toBytes())
                .putShort((short) tcpPort)
                .putInt(requestedTtlSeconds)
                .array();
    }

    public static StoreRequest decodeRequest(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length != REQUEST_LENGTH) {
            throw new IllegalArgumentException("STORE payload must be 38 bytes");
        }
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        byte[] keyBytes = new byte[NodeId.LENGTH_BYTES];
        buffer.get(keyBytes);
        int tcpPort = Short.toUnsignedInt(buffer.getShort());
        long ttlAsUnsignedLong = Integer.toUnsignedLong(buffer.getInt());
        if (ttlAsUnsignedLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("STORE TTL is too large");
        }
        int requestedTtlSeconds = (int) ttlAsUnsignedLong;
        validatePort(tcpPort);
        validateTtl(requestedTtlSeconds);
        return new StoreRequest(new NodeId(keyBytes), tcpPort, requestedTtlSeconds);
    }

    public static byte[] encodeResponse(KdpStatus status, int grantedTtlSeconds) {
        Objects.requireNonNull(status, "status must not be null");
        if (status != KdpStatus.OK) {
            if (grantedTtlSeconds != 0) {
                throw new IllegalArgumentException("failed STORE_RESP must not grant a TTL");
            }
            return new byte[] {(byte) status.wireValue()};
        }
        validateTtl(grantedTtlSeconds);
        return ByteBuffer.allocate(SUCCESS_RESPONSE_LENGTH)
                .put((byte) status.wireValue())
                .putInt(grantedTtlSeconds)
                .array();
    }

    public static StoreResponse decodeResponse(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length < 1) {
            throw new IllegalArgumentException("STORE_RESP must contain a status");
        }
        KdpStatus status = KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0]));
        if (status != KdpStatus.OK) {
            if (payload.length != 1) {
                throw new IllegalArgumentException("failed STORE_RESP must contain only status");
            }
            return new StoreResponse(status, 0);
        }
        if (payload.length != SUCCESS_RESPONSE_LENGTH) {
            throw new IllegalArgumentException("successful STORE_RESP must contain granted TTL");
        }
        long ttlAsUnsignedLong = Integer.toUnsignedLong(ByteBuffer.wrap(payload, 1, Integer.BYTES).getInt());
        if (ttlAsUnsignedLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("granted TTL is too large");
        }
        int grantedTtlSeconds = (int) ttlAsUnsignedLong;
        validateTtl(grantedTtlSeconds);
        return new StoreResponse(status, grantedTtlSeconds);
    }

    private static void validatePort(int port) {
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("tcpPort must be between 1 and 65535");
        }
    }

    private static void validateTtl(int ttlSeconds) {
        if (ttlSeconds < 1) {
            throw new IllegalArgumentException("TTL must be positive");
        }
    }

    public record StoreRequest(NodeId key, int tcpPort, int requestedTtlSeconds) {
        public StoreRequest {
            Objects.requireNonNull(key, "key must not be null");
            validatePort(tcpPort);
            validateTtl(requestedTtlSeconds);
        }
    }

    public record StoreResponse(KdpStatus status, int grantedTtlSeconds) {
        public StoreResponse {
            Objects.requireNonNull(status, "status must not be null");
            if (status == KdpStatus.OK) {
                validateTtl(grantedTtlSeconds);
            } else if (grantedTtlSeconds != 0) {
                throw new IllegalArgumentException("failed STORE_RESP must not grant a TTL");
            }
        }
    }
}
