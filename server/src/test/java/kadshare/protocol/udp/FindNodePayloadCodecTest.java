package kadshare.protocol.udp;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.List;

import kadshare.dht.Contact;
import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FindNodePayloadCodecTest {
    // Verifies FIND_NODE request and successful response payloads round trip.
    @Test
    void roundTripsFindNodeRequestAndSuccessfulResponse() throws Exception {
        NodeId target = NodeId.random();
        Contact contact = new Contact(
                NodeId.random(),
                (Inet4Address) InetAddress.getByName("127.0.0.1"),
                4_000);

        assertEquals(target, FindNodePayloadCodec.decodeRequest(
                FindNodePayloadCodec.encodeRequest(target)));

        FindNodePayloadCodec.FindNodeResponse response =
                FindNodePayloadCodec.decodeResponse(
                        FindNodePayloadCodec.encodeResponse(List.of(contact)));

        assertEquals(KdpStatus.OK, response.status());
        assertEquals(List.of(contact), response.contacts());
    }

    // Verifies a response whose contact bytes do not match its count is rejected.
    @Test
    void rejectsSuccessfulResponseWithWrongContactLength() {
        byte[] malformed = new byte[] {(byte) KdpStatus.OK.wireValue(), 1};

        assertThrows(IllegalArgumentException.class,
                () -> FindNodePayloadCodec.decodeResponse(malformed));
    }
}
