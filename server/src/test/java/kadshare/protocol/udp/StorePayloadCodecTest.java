package kadshare.protocol.udp;

import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StorePayloadCodecTest {
    // Verifies STORE request and successful response preserve all wire fields.
    @Test
    void roundTripsRequestAndSuccessfulResponse() {
        NodeId key = NodeId.random();
        byte[] requestPayload = StorePayloadCodec.encodeRequest(key, 4_001, 3_600);

        assertEquals(
                new StorePayloadCodec.StoreRequest(key, 4_001, 3_600),
                StorePayloadCodec.decodeRequest(requestPayload));
        assertEquals(
                new StorePayloadCodec.StoreResponse(KdpStatus.OK, 3_600),
                StorePayloadCodec.decodeResponse(
                        StorePayloadCodec.encodeResponse(KdpStatus.OK, 3_600)));
    }

    // Verifies a failed STORE response has no granted TTL and malformed TTL is rejected.
    @Test
    void rejectsInvalidTtlAndRoundTripsFailureStatus() {
        assertThrows(IllegalArgumentException.class,
                () -> StorePayloadCodec.encodeRequest(NodeId.random(), 4_001, 0));
        assertEquals(
                new StorePayloadCodec.StoreResponse(KdpStatus.STORAGE_FULL, 0),
                StorePayloadCodec.decodeResponse(
                        StorePayloadCodec.encodeResponse(KdpStatus.STORAGE_FULL, 0)));
    }
}
