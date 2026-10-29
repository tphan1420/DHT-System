package kadshare.protocol.udp;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.List;

import kadshare.dht.Contact;
import kadshare.dht.ProviderEntry;
import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FindValuePayloadCodecTest {
    // Verifies provider and contact response variants preserve their entry types.
    @Test
    void roundTripsProviderAndContactResponses() throws Exception {
        Inet4Address loopback = (Inet4Address) InetAddress.getByName("127.0.0.1");
        ProviderEntry provider = new ProviderEntry(NodeId.random(), loopback, 4_001);
        Contact contact = new Contact(NodeId.random(), loopback, 4_000);

        FindValuePayloadCodec.FindValueResponse providerResponse =
                FindValuePayloadCodec.decodeResponse(
                        FindValuePayloadCodec.encodeProviders(List.of(provider)));
        FindValuePayloadCodec.FindValueResponse contactResponse =
                FindValuePayloadCodec.decodeResponse(
                        FindValuePayloadCodec.encodeContacts(List.of(contact)));

        assertEquals(FindValuePayloadCodec.EntryKind.PROVIDER, providerResponse.kind());
        assertEquals(List.of(provider), providerResponse.providers());
        assertEquals(FindValuePayloadCodec.EntryKind.CONTACT, contactResponse.kind());
        assertEquals(List.of(contact), contactResponse.contacts());
    }
}
