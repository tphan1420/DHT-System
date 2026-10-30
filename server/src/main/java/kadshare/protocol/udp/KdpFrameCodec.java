package kadshare.protocol.udp;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

import kadshare.model.NodeId;

public class KdpFrameCodec {
    private static final byte MAGIC_FIRST = 'K';
    private static final byte MAGIC_SECOND = 'D';
    private static final byte VERSION = 1;
    private static final int HEADER_LENGTH = 46;
    static final int MAX_DATAGRAM_LENGTH = 1200;
    private static final int MAX_PAYLOAD_LENGTH = MAX_DATAGRAM_LENGTH - HEADER_LENGTH;

    public static byte[] encode(KdpFrame frame) {
        Objects.requireNonNull(frame, "frame must not be null");

        byte[] p = frame.payload();
        int n = p.length;

        if (n > MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException("payload is too large");
        }

        ByteBuffer b = ByteBuffer
                .allocate(HEADER_LENGTH + n)
                .order(ByteOrder.BIG_ENDIAN);

        b.put(MAGIC_FIRST);
        b.put(MAGIC_SECOND);
        b.put(VERSION);
        b.put((byte) frame.type().wireValue());
        b.putLong(frame.rpcId());
        b.put(frame.senderId().toBytes());
        b.putShort((short) n);
        b.put(p);

        return b.array();
    }

    public static KdpFrame decode(byte[] data, int len) {
        Objects.requireNonNull(data, "data must not be null");
        
        if (len < HEADER_LENGTH || len > MAX_DATAGRAM_LENGTH || len > data.length) {
            throw new IllegalArgumentException("invalid KDP datagram length");
        }

        ByteBuffer b = ByteBuffer.wrap(data, 0, len)
                .order(ByteOrder.BIG_ENDIAN);

        if (b.get() != MAGIC_FIRST || b.get() != MAGIC_SECOND) {
            throw new IllegalArgumentException("invalid KDP magic");
        }

        if (b.get() != VERSION) {
            throw new IllegalArgumentException("unsupported KDP version");
        }

        KdpMessageType t = KdpMessageType.fromWireValue(Byte.toUnsignedInt(b.get()));

        long id = b.getLong();

        byte[] sender = new byte[NodeId.LENGTH_BYTES];
        b.get(sender);

        int n = Short.toUnsignedInt(b.getShort());
        if (n != len - HEADER_LENGTH) {
            throw new IllegalArgumentException("invalid KDP payload length");
        }

        byte[] p = new byte[n];
        b.get(p);

        return new KdpFrame(t, id, new NodeId(sender), p);
    }


}
