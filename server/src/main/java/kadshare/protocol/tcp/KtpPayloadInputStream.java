package kadshare.protocol.tcp;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

final class KtpPayloadInputStream extends InputStream {
    private final InputStream input;
    private int remaining;

    KtpPayloadInputStream(InputStream input, int length) {
        this.input = Objects.requireNonNull(input, "input");
        if (length < 0 || length > KtpHeader.MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException("Invalid KTP body length");
        }
        remaining = length;
    }

    @Override
    public int read() throws IOException {
        if (remaining == 0) {
            return -1;
        }
        int value = input.read();
        if (value < 0) {
            throw new EOFException("Incomplete KTP payload");
        }
        remaining--;
        return value;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        if (length == 0) {
            return 0;
        }
        if (remaining == 0) {
            return -1;
        }
        int count = input.read(buffer, offset, Math.min(length, remaining));
        if (count < 0) {
            throw new EOFException("Incomplete KTP payload");
        }
        remaining -= count;
        return count;
    }

    void discard() throws IOException {
        KtpFrameCodec.copyPayload(this, OutputStream.nullOutputStream(), remaining);
    }
}
