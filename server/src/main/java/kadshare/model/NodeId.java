package kadshare.model;

import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;

public final class NodeId {
    public static final int LENGTH_BYTES = 32;

    private final byte[] bytes;

    public NodeId(byte[] bytes) {
        if (bytes == null || bytes.length != LENGTH_BYTES) {
            throw new IllegalArgumentException(
                    "NodeId must contain exactly " + LENGTH_BYTES + " bytes");
        }
        this.bytes = Arrays.copyOf(bytes, LENGTH_BYTES);
    }

    public static NodeId random() {
        byte[] bytes = new byte[LENGTH_BYTES];
        new SecureRandom().nextBytes(bytes);
        return new NodeId(bytes);
    }

    public static NodeId fromHex(String hex) {
        byte[] bytes = HexFormat.of().parseHex(hex);
        return new NodeId(bytes);
    }

    public byte[] toBytes() {
        return Arrays.copyOf(bytes, LENGTH_BYTES);
    }

    public String toHex() {
        return HexFormat.of().formatHex(bytes);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof NodeId nodeId
                && Arrays.equals(bytes, nodeId.bytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
        return toHex();
    }
}