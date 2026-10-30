package kadshare.dht;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import kadshare.model.NodeId;

/** Persists routing contacts as unverified candidates in routing-table.json. */
public final class RoutingTableSnapshotStore {
    public static final String FILE_NAME = "routing-table.json";
    private static final int MAX_SNAPSHOT_BYTES = 1_048_576;
    private static final Pattern SNAPSHOT_PATTERN = Pattern.compile(
            "\\A\\s*\\{\\s*\\\"version\\\"\\s*:\\s*1\\s*,\\s*\\\"contacts\\\"\\s*:\\s*\\[(.*)]\\s*}\\s*\\z",
            Pattern.DOTALL);
    private static final Pattern CONTACT_PATTERN = Pattern.compile(
            "\\s*\\{\\s*\\\"nodeId\\\"\\s*:\\s*\\\"([0-9a-f]{64})\\\"\\s*,"
                    + "\\s*\\\"ip\\\"\\s*:\\s*\\\"([0-9.]+)\\\"\\s*,"
                    + "\\s*\\\"udpPort\\\"\\s*:\\s*([0-9]+)\\s*}");

    private final Path snapshotFile;

    public RoutingTableSnapshotStore(Path dataDirectory) {
        Objects.requireNonNull(dataDirectory, "dataDirectory must not be null");
        this.snapshotFile = dataDirectory.resolve(FILE_NAME);
    }

    public void save(RoutingTable routingTable) throws IOException {
        Objects.requireNonNull(routingTable, "routingTable must not be null");
        Path parent = snapshotFile.getParent();
        Files.createDirectories(parent);

        Path temporaryFile = Files.createTempFile(parent, "routing-table-", ".tmp");
        try {
            Files.writeString(temporaryFile, encode(routingTable.contactsSnapshot()),
                    StandardCharsets.UTF_8, StandardOpenOption.TRUNCATE_EXISTING);
            moveAtomicallyWhenSupported(temporaryFile, snapshotFile);
        } finally {
            Files.deleteIfExists(temporaryFile);
        }
    }

    /**
     * Reads contacts as candidates only. The caller must verify a candidate by
     * KDP before adding it to a live routing table.
     */
    public List<Contact> loadCandidates() throws IOException {
        if (Files.notExists(snapshotFile)) {
            return List.of();
        }

        long size = Files.size(snapshotFile);
        if (size > MAX_SNAPSHOT_BYTES) {
            throw new IOException("routing snapshot exceeds " + MAX_SNAPSHOT_BYTES + " bytes");
        }

        byte[] bytes = Files.readAllBytes(snapshotFile);
        if (bytes.length > MAX_SNAPSHOT_BYTES) {
            throw new IOException("routing snapshot exceeds " + MAX_SNAPSHOT_BYTES + " bytes");
        }
        return decode(new String(bytes, StandardCharsets.UTF_8));
    }

    Path snapshotFile() {
        return snapshotFile;
    }

    private static String encode(List<Contact> contacts) {
        StringBuilder json = new StringBuilder("{\n  \"version\": 1,\n  \"contacts\": [");
        for (int index = 0; index < contacts.size(); index++) {
            Contact contact = contacts.get(index);
            if (index > 0) {
                json.append(',');
            }
            json.append("\n    {\"nodeId\":\"")
                    .append(contact.nodeId().toHex())
                    .append("\",\"ip\":\"")
                    .append(contact.address().getHostAddress())
                    .append("\",\"udpPort\":")
                    .append(contact.udpPort())
                    .append('}');
        }
        return json.append("\n  ]\n}\n").toString();
    }

    private static List<Contact> decode(String json) throws IOException {
        Matcher snapshotMatcher = SNAPSHOT_PATTERN.matcher(json);
        if (!snapshotMatcher.matches()) {
            throw new IOException("routing snapshot has an invalid schema");
        }

        String contactsJson = snapshotMatcher.group(1);
        List<Contact> contacts = new ArrayList<>();
        int position = 0;
        boolean expectContact = !contactsJson.isBlank();

        while (expectContact) {
            Matcher contactMatcher = CONTACT_PATTERN.matcher(contactsJson);
            contactMatcher.region(position, contactsJson.length());
            if (!contactMatcher.lookingAt()) {
                throw new IOException("routing snapshot has an invalid contact");
            }

            contacts.add(toContact(contactMatcher));
            position = contactMatcher.end();

            while (position < contactsJson.length()
                    && Character.isWhitespace(contactsJson.charAt(position))) {
                position++;
            }
            if (position == contactsJson.length()) {
                break;
            }
            if (contactsJson.charAt(position) != ',') {
                throw new IOException("routing snapshot contacts must be comma separated");
            }
            position++;
        }

        return List.copyOf(contacts);
    }

    private static Contact toContact(Matcher matcher) throws IOException {
        try {
            NodeId nodeId = NodeId.fromHex(matcher.group(1));
            Inet4Address address = parseIpv4(matcher.group(2));
            int udpPort = Integer.parseInt(matcher.group(3));
            return new Contact(nodeId, address, udpPort);
        } catch (IllegalArgumentException exception) {
            throw new IOException("routing snapshot contains an invalid contact", exception);
        }
    }

    private static Inet4Address parseIpv4(String value) throws IOException {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 4) {
            throw new IOException("routing snapshot contains an invalid IPv4 address");
        }

        byte[] bytes = new byte[4];
        for (int index = 0; index < parts.length; index++) {
            try {
                int part = Integer.parseInt(parts[index]);
                if (part < 0 || part > 255) {
                    throw new IOException("routing snapshot contains an invalid IPv4 address");
                }
                bytes[index] = (byte) part;
            } catch (NumberFormatException exception) {
                throw new IOException("routing snapshot contains an invalid IPv4 address", exception);
            }
        }

        try {
            return (Inet4Address) InetAddress.getByAddress(bytes);
        } catch (IOException exception) {
            throw new IOException("routing snapshot contains an invalid IPv4 address", exception);
        }
    }

    private static void moveAtomicallyWhenSupported(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException exception) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
