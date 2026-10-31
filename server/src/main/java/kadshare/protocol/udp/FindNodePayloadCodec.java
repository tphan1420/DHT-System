package kadshare.protocol.udp;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import kadshare.dht.Contact;
import kadshare.model.NodeId;

/** Codec for the FIND_NODE request and FIND_NODE_RESP payloads defined by KDP/1. */
public final class FindNodePayloadCodec {
    public static final int CONTACT_LENGTH = 38;
    public static final int MAX_CONTACTS = 30;

    private FindNodePayloadCodec() {
    }

    public static byte[] encodeRequest(NodeId target) {
        Objects.requireNonNull(target, "target must not be null");
        return target.toBytes();
    }

    public static NodeId decodeRequest(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length != NodeId.LENGTH_BYTES) {
            throw new IllegalArgumentException("FIND_NODE target must be 32 bytes");
        }
        return new NodeId(payload);
    }

    public static byte[] encodeResponse(List<Contact> contacts) {
        Objects.requireNonNull(contacts, "contacts must not be null");
        if (contacts.size() > MAX_CONTACTS) {
            throw new IllegalArgumentException("FIND_NODE response has too many contacts");
        }

        ByteBuffer buffer = ByteBuffer.allocate(2 + contacts.size() * CONTACT_LENGTH);
        buffer.put((byte) KdpStatus.OK.wireValue());
        buffer.put((byte) contacts.size());
        for (Contact contact : contacts) {
            buffer.put(contact.nodeId().toBytes());
            buffer.put(contact.address().getAddress());
            buffer.putShort((short) contact.udpPort());
        }
        return buffer.array();
    }

    public static FindNodeResponse decodeResponse(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length < 1) {
            throw new IllegalArgumentException("FIND_NODE_RESP must contain a status");
        }

        KdpStatus status = KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0]));
        if (status != KdpStatus.OK) {
            if (payload.length != 1) {
                throw new IllegalArgumentException("failed FIND_NODE_RESP must contain only status");
            }
            return new FindNodeResponse(status, List.of());
        }

        if (payload.length < 2) {
            throw new IllegalArgumentException("successful FIND_NODE_RESP must contain a count");
        }

        int count = Byte.toUnsignedInt(payload[1]);
        if (count > MAX_CONTACTS || payload.length != 2 + count * CONTACT_LENGTH) {
            throw new IllegalArgumentException("FIND_NODE_RESP has an invalid contact list");
        }

        ByteBuffer buffer = ByteBuffer.wrap(payload, 2, payload.length - 2);
        List<Contact> contacts = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            byte[] nodeId = new byte[NodeId.LENGTH_BYTES];
            byte[] address = new byte[4];
            buffer.get(nodeId);
            buffer.get(address);
            int udpPort = Short.toUnsignedInt(buffer.getShort());
            contacts.add(new Contact(new NodeId(nodeId), toIpv4(address), udpPort));
        }
        return new FindNodeResponse(status, List.copyOf(contacts));
    }

    private static Inet4Address toIpv4(byte[] address) {
        try {
            return (Inet4Address) InetAddress.getByAddress(address);
        } catch (UnknownHostException exception) {
            throw new IllegalArgumentException("invalid IPv4 address", exception);
        }
    }

    public record FindNodeResponse(KdpStatus status, List<Contact> contacts) {
        public FindNodeResponse {
            Objects.requireNonNull(status, "status must not be null");
            contacts = List.copyOf(contacts);
        }
    }
}
