package kadshare.protocol.udp;

import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KdpFrameCodecTest {
    // Verifies a PING frame round trips through the wire codec.
    @Test
    void encodesAndDecodesPingFrame() {
        byte[] senderBytes = new byte[NodeId.LENGTH_BYTES];
        for (int i = 0; i < senderBytes.length; i++) {
            senderBytes[i] = (byte) i;
        }

        KdpFrame sent = new KdpFrame(
                KdpMessageType.PING,
                42L,
                new NodeId(senderBytes),
                new byte[] {10, 20, 30});

        byte[] wire = KdpFrameCodec.encode(sent);
        KdpFrame received = KdpFrameCodec.decode(wire, wire.length);

        assertEquals(49, wire.length);
        assertEquals(sent.type(), received.type());
        assertEquals(sent.rpcId(), received.rpcId());
        assertEquals(sent.senderId(), received.senderId());
        assertArrayEquals(sent.payload(), received.payload());
    }

    // Verifies decoding honors datagram length instead of buffer capacity.
    @Test
    void decodesUsingActualDatagramLengthInsteadOfBufferCapacity() {
        KdpFrame frame = new KdpFrame(
                KdpMessageType.PING,
                7L,
                NodeId.random(),
                new byte[0]);

        byte[] wire = KdpFrameCodec.encode(frame);
        byte[] buffer = Arrays.copyOf(wire, 1201);

        KdpFrame decoded = KdpFrameCodec.decode(buffer, wire.length);

        assertEquals(frame.type(), decoded.type());
        assertEquals(frame.rpcId(), decoded.rpcId());
        assertEquals(frame.senderId(), decoded.senderId());
        assertArrayEquals(frame.payload(), decoded.payload());
    }

    // Verifies frames with an invalid magic prefix are rejected.
    @Test
    void rejectsInvalidMagic() {
        byte[] wire = KdpFrameCodec.encode(new KdpFrame(
                KdpMessageType.PING, 1L, NodeId.random(), new byte[0]));
        wire[0] = 'X';

        assertThrows(IllegalArgumentException.class,
                () -> KdpFrameCodec.decode(wire, wire.length));
    }

    // Verifies frames whose declared and actual payload lengths differ are rejected.
    @Test
    void rejectsMismatchedPayloadLength() {
        byte[] wire = KdpFrameCodec.encode(new KdpFrame(
                KdpMessageType.PING, 1L, NodeId.random(), new byte[] {1, 2}));
        wire[45] = 3;

        assertThrows(IllegalArgumentException.class,
                () -> KdpFrameCodec.decode(wire, wire.length));
    }
}
