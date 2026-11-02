package kadshare.protocol.tcp;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;

import static org.junit.jupiter.api.Assertions.*;

class KtpPayloadInputStreamTest {
    @Test
    void stopsAtBoundaryWithoutConsumingFollowingBytes() throws Exception {
        ByteArrayInputStream original = new ByteArrayInputStream(new byte[] {1, 2, 3, 99});
        KtpPayloadInputStream payload = new KtpPayloadInputStream(original, 3);
        assertArrayEquals(new byte[] {1, 2, 3}, payload.readAllBytes());
        assertEquals(-1, payload.read());
        assertEquals(99, original.read());
    }

    @Test
    void discardUsesRemainingCountAndStopsAtBoundary() throws Exception {
        ByteArrayInputStream original = new ByteArrayInputStream(new byte[] {1, 2, 3, 99});
        KtpPayloadInputStream payload = new KtpPayloadInputStream(original, 3);
        assertEquals(1, payload.read());
        payload.discard();
        payload.discard();
        assertEquals(99, original.read());
    }

    @Test
    void truncatedPayloadFailsBothReadAndDiscard() {
        assertThrows(EOFException.class, () -> new KtpPayloadInputStream(
                new ByteArrayInputStream(new byte[] {1}), 2).readAllBytes());
        assertThrows(EOFException.class, () -> new KtpPayloadInputStream(
                new ByteArrayInputStream(new byte[0]), 1).discard());
    }

    @Test
    void closeDoesNotCloseUnderlyingStream() throws Exception {
        InputStream original = new ByteArrayInputStream(new byte[] {7}) {
            @Override
            public void close() {
                fail("Caller owns original stream");
            }
        };
        KtpPayloadInputStream payload = new KtpPayloadInputStream(original, 1);
        payload.close();
        assertEquals(7, original.read());
    }

    @Test
    void rejectsBadLengthsAndHonorsZeroReadAtBoundary() throws Exception {
        InputStream original = new ByteArrayInputStream(new byte[0]);
        assertThrows(IllegalArgumentException.class, () -> new KtpPayloadInputStream(original, -1));
        assertThrows(IllegalArgumentException.class,
                () -> new KtpPayloadInputStream(original, KtpHeader.MAX_PAYLOAD_LENGTH + 1));
        KtpPayloadInputStream empty = new KtpPayloadInputStream(original, 0);
        assertEquals(0, empty.read(new byte[1], 0, 0));
        assertEquals(-1, empty.read());
    }

    @Test
    void propagatesNetworkReadFailure() {
        KtpPayloadInputStream payload = new KtpPayloadInputStream(new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset");
            }
        }, 1);
        assertThrows(IOException.class, payload::discard);
    }
}
