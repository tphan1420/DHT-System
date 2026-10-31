package kadshare.protocol.udp;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import kadshare.dht.Contact;
import kadshare.dht.ProviderEntry;
import kadshare.model.NodeId;

/** Codec for FIND_VALUE and FIND_VALUE_RESP payloads defined by KDP/1. */
public final class FindValuePayloadCodec {
    public static final int ENTRY_LENGTH = 38;
    public static final int MAX_ENTRIES = 30;

    private FindValuePayloadCodec() {
    }

    public static byte[] encodeRequest(NodeId key) {
        Objects.requireNonNull(key, "key must not be null");
        return key.toBytes();
    }

    public static NodeId decodeRequest(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length != NodeId.LENGTH_BYTES) {
            throw new IllegalArgumentException("FIND_VALUE key must be 32 bytes");
        }
        return new NodeId(payload);
    }

    public static byte[] encodeProviders(List<ProviderEntry> providers) {
        ByteBuffer buffer = responseBuffer(EntryKind.PROVIDER, providers.size());
        for (ProviderEntry provider : providers) {
            buffer.put(provider.nodeId().toBytes());
            buffer.put(provider.address().getAddress());
            buffer.putShort((short) provider.tcpPort());
        }
        return buffer.array();
    }

    public static byte[] encodeContacts(List<Contact> contacts) {
        ByteBuffer buffer = responseBuffer(EntryKind.CONTACT, contacts.size());
        for (Contact contact : contacts) {
            buffer.put(contact.nodeId().toBytes());
            buffer.put(contact.address().getAddress());
            buffer.putShort((short) contact.udpPort());
        }
        return buffer.array();
    }

    public static FindValueResponse decodeResponse(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload.length < 1) {
            throw new IllegalArgumentException("FIND_VALUE_RESP must contain a status");
        }
        KdpStatus status = KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0]));
        if (status != KdpStatus.OK) {
            if (payload.length != 1) {
                throw new IllegalArgumentException("failed FIND_VALUE_RESP must contain only status");
            }
            return new FindValueResponse(status, null, List.of(), List.of());
        }
        if (payload.length < 3) {
            throw new IllegalArgumentException("successful FIND_VALUE_RESP must contain kind and count");
        }
        EntryKind kind = EntryKind.fromWireValue(Byte.toUnsignedInt(payload[1]));
        int count = Byte.toUnsignedInt(payload[2]);
        if (count > MAX_ENTRIES || payload.length != 3 + count * ENTRY_LENGTH) {
            throw new IllegalArgumentException("FIND_VALUE_RESP has an invalid entry list");
        }

        ByteBuffer buffer = ByteBuffer.wrap(payload, 3, payload.length - 3);
        if (kind == EntryKind.PROVIDER) {
            List<ProviderEntry> providers = new ArrayList<>(count);
            for (int index = 0; index < count; index++) {
                providers.add(new ProviderEntry(readNodeId(buffer), readIpv4(buffer), readPort(buffer)));
            }
            return new FindValueResponse(status, kind, List.copyOf(providers), List.of());
        }

        List<Contact> contacts = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            contacts.add(new Contact(readNodeId(buffer), readIpv4(buffer), readPort(buffer)));
        }
        return new FindValueResponse(status, kind, List.of(), List.copyOf(contacts));
    }

    private static ByteBuffer responseBuffer(EntryKind kind, int count) {
        if (count > MAX_ENTRIES) {
            throw new IllegalArgumentException("FIND_VALUE response has too many entries");
        }
        ByteBuffer buffer = ByteBuffer.allocate(3 + count * ENTRY_LENGTH);
        buffer.put((byte) KdpStatus.OK.wireValue());
        buffer.put((byte) kind.wireValue());
        buffer.put((byte) count);
        return buffer;
    }

    private static NodeId readNodeId(ByteBuffer buffer) {
        byte[] nodeId = new byte[NodeId.LENGTH_BYTES];
        buffer.get(nodeId);
        return new NodeId(nodeId);
    }

    private static Inet4Address readIpv4(ByteBuffer buffer) {
        byte[] address = new byte[4];
        buffer.get(address);
        try {
            return (Inet4Address) InetAddress.getByAddress(address);
        } catch (UnknownHostException exception) {
            throw new IllegalArgumentException("invalid IPv4 address", exception);
        }
    }

    private static int readPort(ByteBuffer buffer) {
        return Short.toUnsignedInt(buffer.getShort());
    }

    public enum EntryKind {
        PROVIDER(0),
        CONTACT(1);

        private final int wireValue;

        EntryKind(int wireValue) {
            this.wireValue = wireValue;
        }

        public int wireValue() {
            return wireValue;
        }

        static EntryKind fromWireValue(int wireValue) {
            for (EntryKind kind : values()) {
                if (kind.wireValue == wireValue) {
                    return kind;
                }
            }
            throw new IllegalArgumentException("unknown FIND_VALUE entry kind");
        }
    }

    public record FindValueResponse(
            KdpStatus status,
            EntryKind kind,
            List<ProviderEntry> providers,
            List<Contact> contacts) {
        public FindValueResponse {
            Objects.requireNonNull(status, "status must not be null");
            providers = List.copyOf(providers);
            contacts = List.copyOf(contacts);
            if (status == KdpStatus.OK && kind == null) {
                throw new IllegalArgumentException("successful response must contain a kind");
            }
        }
    }
}
