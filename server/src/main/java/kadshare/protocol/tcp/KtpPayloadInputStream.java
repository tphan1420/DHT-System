package kadshare.protocol.tcp;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

final class KtpPayloadInputStream extends InputStream {
    private final InputStream input;
    private int remaining;
    private IOException readFailure;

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
        try {
            int value = input.read();
            if (value < 0) {
                throw new EOFException("Incomplete KTP payload");
            }
            remaining--;
            return value;
        } catch (IOException exception) {
            readFailure = exception;
            throw exception;
        }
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
        try {
            int count = input.read(buffer, offset, Math.min(length, remaining));
            if (count < 0) {
                throw new EOFException("Incomplete KTP payload");
            }
            remaining -= count;
            return count;
        } catch (IOException exception) {
            readFailure = exception;
            throw exception;
        }
    }

    IOException readFailure() {
        return readFailure;
    }

    void discard() throws IOException {
        KtpFrameCodec.copyPayload(this, OutputStream.nullOutputStream(), remaining);
    }
}
