package kadshare.protocol.tcp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class KtpFrameCodecTest {
    private byte[] encode(KtpHeader header) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, header);
        return output.toByteArray();
    }

    private InputStream fragmented(byte[] bytes) {
        return new FilterInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            public int read(byte[] buffer, int offset, int length) throws IOException {
                return super.read(buffer, offset, Math.min(length, 1));
            }
        };
    }

    @Test
    void writesExactHeaderInNetworkByteOrder() throws Exception {
        assertArrayEquals(new byte[] {0x4B, 0x54, 1, (byte) 0x83,
                        (byte) 0x89, (byte) 0xAB, (byte) 0xCD, (byte) 0xEF,
                        0, 0, 1, 2},
                encode(new KtpHeader(0x83, 0x89AB_CDEFL, 258)));
    }

    @Test
    void readsIndependentWireFixtureWithUnsignedRequestId() throws Exception {
        byte[] bytes = {0x4B, 0x54, 1, (byte) 0xFF,
                (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0, 0, 0, 0};
        assertEquals(new KtpHeader(255, 0xFFFF_FFFFL, 0),
                KtpFrameCodec.readHeader(fragmented(bytes)));
    }

    @Test
    void headerReadStopsBeforePayloadAndPreservesUnknownType() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(bytes, new KtpHeader(0x70, 23, 2));
        bytes.write(new byte[] {5, 6});
        InputStream input = fragmented(bytes.toByteArray());
        assertEquals(new KtpHeader(0x70, 23, 2), KtpFrameCodec.readHeader(input));
        assertEquals(5, input.read());
        assertEquals(6, input.read());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 4, 11})
    void rejectsMissingOrTruncatedHeader(int length) throws Exception {
        byte[] bytes = Arrays.copyOf(encode(new KtpHeader(1, 0, 0)), length);
        assertThrows(EOFException.class,
                () -> KtpFrameCodec.readHeader(fragmented(bytes)));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void rejectsBadMagicOrVersion(int index) throws Exception {
        byte[] bytes = encode(new KtpHeader(1, 0, 0));
        bytes[index] = 0;
        assertThrows(IOException.class,
                () -> KtpFrameCodec.readHeader(new ByteArrayInputStream(bytes)));
    }

    @ParameterizedTest
    @ValueSource(longs = {1_048_577L, 2_147_483_648L, 4_294_967_295L})
    void rejectsOversizedUnsignedLengthBeforeReadingBody(long length) throws Exception {
        byte[] bytes = encode(new KtpHeader(1, 0, 0));
        ByteBuffer.wrap(bytes).putInt(8, (int) length);
        InputStream input = new ByteArrayInputStream(bytes) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int count) {
                if (available() == 0) {
                    fail("Body must not be read for an oversized header");
                }
                return super.read(buffer, offset, count);
            }
        };
        assertThrows(IOException.class, () -> KtpFrameCodec.readHeader(input));
    }

    @Test
    void readsMaximumAllowedLengthWithoutAllocatingPayload() throws Exception {
        KtpHeader header = new KtpHeader(0x83, 0, KtpHeader.MAX_PAYLOAD_LENGTH);
        assertEquals(header, KtpFrameCodec.readHeader(new ByteArrayInputStream(encode(header))));
    }

    @Test
    void copiesFragmentedPayloadAndLeavesFollowingBytesUnread() throws Exception {
        InputStream input = fragmented(new byte[] {1, 2, 3, 4, 99});
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.copyPayload(input, output, 4);
        assertArrayEquals(new byte[] {1, 2, 3, 4}, output.toByteArray());
        assertEquals(99, input.read());
    }

    @Test
    void copiesMaximumPayloadUsingBoundedReads() throws Exception {
        byte[] bytes = new byte[KtpHeader.MAX_PAYLOAD_LENGTH];
        new Random(42).nextBytes(bytes);
        InputStream input = new ByteArrayInputStream(bytes) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                assertTrue(buffer.length <= 8192);
                assertTrue(length <= 8192);
                return super.read(buffer, offset, length);
            }
        };
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.copyPayload(input, output, bytes.length);
        assertArrayEquals(bytes, output.toByteArray());
    }

    @Test
    void rejectsTruncatedPayload() {
        assertThrows(EOFException.class, () -> KtpFrameCodec.copyPayload(
                fragmented(new byte[] {1, 2}), new ByteArrayOutputStream(), 3));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 1_048_577})
    void rejectsInvalidCopyLengthWithoutReading(int length) {
        InputStream input = new InputStream() {
            @Override
            public int read() {
                fail("Invalid length must be rejected before reading");
                return -1;
            }
        };
        assertThrows(IllegalArgumentException.class,
                () -> KtpFrameCodec.copyPayload(input, new ByteArrayOutputStream(), length));
    }

    @Test
    void zeroLengthDoesNotReadOrWrite() throws Exception {
        InputStream input = new InputStream() {
            @Override
            public int read() {
                fail("Zero payload must not be read");
                return -1;
            }
        };
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) {
                fail("Zero payload must not be written");
            }
        };
        KtpFrameCodec.copyPayload(input, output, 0);
    }

    @Test
    void handlesZeroBulkReadWithoutSpinning() throws Exception {
        InputStream input = new ByteArrayInputStream(new byte[] {7, 8}) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                return 0;
            }
        };
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.copyPayload(input, output, 2);
        assertArrayEquals(new byte[] {7, 8}, output.toByteArray());
    }

    @Test
    void propagatesReadTimeoutToConnectionOwner() {
        InputStream input = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new SocketTimeoutException("no progress");
            }
        };
        assertThrows(SocketTimeoutException.class, () -> KtpFrameCodec.readHeader(input));
        assertThrows(SocketTimeoutException.class,
                () -> KtpFrameCodec.copyPayload(input, new ByteArrayOutputStream(), 1));
    }

    @Test
    void propagatesOutputFailure() throws Exception {
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("write failed");
            }
        };
        assertThrows(IOException.class,
                () -> KtpFrameCodec.writeHeader(output, new KtpHeader(1, 0, 1)));
        assertThrows(IOException.class, () -> KtpFrameCodec.copyPayload(
                new ByteArrayInputStream(new byte[] {1}), output, 1));
    }

    @Test
    void leavesStreamsOpenAndDoesNotFlush() throws Exception {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        KtpHeader header = new KtpHeader(1, 0, 2);
        KtpFrameCodec.writeHeader(wire, header);
        wire.write(new byte[] {1, 2});
        InputStream input = new ByteArrayInputStream(wire.toByteArray()) {
            @Override
            public void close() {
                fail("Caller owns input");
            }
        };
        OutputStream output = new ByteArrayOutputStream() {
            @Override
            public void close() {
                fail("Caller owns output");
            }
            @Override
            public void flush() {
                fail("Caller controls flushing");
            }
        };
        KtpFrameCodec.writeHeader(output, header);
        assertEquals(header, KtpFrameCodec.readHeader(input));
        KtpFrameCodec.copyPayload(input, output, 2);
    }
}
