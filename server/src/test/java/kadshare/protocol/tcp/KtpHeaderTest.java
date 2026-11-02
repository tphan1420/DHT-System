package kadshare.protocol.tcp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class KtpHeaderTest {
    @Test
    void acceptsUnsignedLimitsAndMaximumPayload() {
        KtpHeader header = new KtpHeader(255, 0xFFFF_FFFFL, 1_048_576);
        assertEquals(255, header.type());
        assertEquals(0xFFFF_FFFFL, header.requestId());
        assertEquals(1_048_576, header.payloadLength());
        assertEquals(new KtpHeader(0, 0, 0), new KtpHeader(0, 0, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 256})
    void rejectsTypeOutsideUnsignedByte(int type) {
        assertThrows(IllegalArgumentException.class, () -> new KtpHeader(type, 0, 0));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1L, 4_294_967_296L})
    void rejectsRequestIdOutsideUnsignedInt(long requestId) {
        assertThrows(IllegalArgumentException.class, () -> new KtpHeader(1, requestId, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 1_048_577})
    void rejectsInvalidPayloadLength(int length) {
        assertThrows(IllegalArgumentException.class, () -> new KtpHeader(1, 0, length));
    }
}
