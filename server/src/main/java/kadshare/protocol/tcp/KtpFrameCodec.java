package kadshare.protocol.tcp;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

public final class KtpFrameCodec {
    public static final int HEADER_LENGTH = 12;
    private static final int BUFFER_SIZE = 8192;

    private KtpFrameCodec() {
    }

    public static KtpHeader readHeader(InputStream input) throws IOException {
        Objects.requireNonNull(input, "input");
        byte[] bytes = new byte[HEADER_LENGTH];
        new DataInputStream(input).readFully(bytes);
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        if (buffer.get() != 'K' || buffer.get() != 'T') {
            throw new IOException("Invalid KTP magic");
        }
        if (buffer.get() != 1) {
            throw new IOException("Unsupported KTP version");
        }
        int type = Byte.toUnsignedInt(buffer.get());
        long requestId = Integer.toUnsignedLong(buffer.getInt());
        long length = Integer.toUnsignedLong(buffer.getInt());
        if (length > KtpHeader.MAX_PAYLOAD_LENGTH) {
            throw new IOException("KTP payload length exceeds protocol limits");
        }
        return new KtpHeader(type, requestId, (int) length);
    }

    public static void writeHeader(OutputStream output, KtpHeader header) throws IOException {
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(header, "header");
        byte[] bytes = ByteBuffer.allocate(HEADER_LENGTH)
                .order(ByteOrder.BIG_ENDIAN)
                .put((byte) 'K')
                .put((byte) 'T')
                .put((byte) 1)
                .put((byte) header.type())
                .putInt((int) header.requestId())
                .putInt(header.payloadLength())
                .array();
        output.write(bytes);
    }

    public static void copyPayload(InputStream input, OutputStream output, int length)
            throws IOException {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(output, "output");
        if (length < 0 || length > KtpHeader.MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException("KTP payload length exceeds protocol limits");
        }
        if (length == 0) {
            return;
        }
        byte[] buffer = new byte[Math.min(BUFFER_SIZE, length)];
        int remaining = length;
        while (remaining > 0) {
            int count = input.read(buffer, 0, Math.min(buffer.length, remaining));
            if (count < 0) {
                throw new EOFException("Incomplete KTP payload");
            }
            if (count == 0) {
                int value = input.read();
                if (value < 0) {
                    throw new EOFException("Incomplete KTP payload");
                }
                output.write(value);
                remaining--;
            } else {
                output.write(buffer, 0, count);
                remaining -= count;
            }
        }
    }
}
