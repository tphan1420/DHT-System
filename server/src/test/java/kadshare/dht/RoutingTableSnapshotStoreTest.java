package kadshare.dht;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.Inet4Address;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import kadshare.model.NodeId;

class RoutingTableSnapshotStoreTest {
    @TempDir
    Path dataDirectory;

    // Verifies saved contacts can be loaded as unverified candidates.
    @Test
    void savesAndLoadsContactsAsCandidates() throws Exception {
        RoutingTable table = new RoutingTable(nodeIdWithByte(0, 0), 4);
        Contact near = contact(nodeIdWithByte(31, 1), "127.0.0.1", 4000);
        Contact far = contact(nodeIdWithByte(0, 0x80), "192.168.1.10", 5000);
        table.observe(near);
        table.observe(far);
        RoutingTableSnapshotStore store = new RoutingTableSnapshotStore(dataDirectory);

        store.save(table);

        assertEquals(List.of(near, far), store.loadCandidates());
        assertEquals(dataDirectory.resolve(RoutingTableSnapshotStore.FILE_NAME),
                store.snapshotFile());
    }

    // Verifies a missing snapshot produces no candidates.
    @Test
    void returnsEmptyCandidatesWhenSnapshotDoesNotExist() throws Exception {
        RoutingTableSnapshotStore store = new RoutingTableSnapshotStore(dataDirectory);

        assertEquals(List.of(), store.loadCandidates());
    }

    // Verifies malformed snapshot data is rejected.
    @Test
    void rejectsMalformedSnapshot() throws Exception {
        RoutingTableSnapshotStore store = new RoutingTableSnapshotStore(dataDirectory);
        Files.writeString(store.snapshotFile(), "{\"version\":1,\"contacts\":[not-json]}");

        assertThrows(IOException.class, store::loadCandidates);
    }

    private static NodeId nodeIdWithByte(int index, int value) {
        byte[] bytes = new byte[NodeId.LENGTH_BYTES];
        bytes[index] = (byte) value;
        return new NodeId(bytes);
    }

    private static Contact contact(NodeId nodeId, String address, int port) throws Exception {
        return new Contact(nodeId, (Inet4Address) Inet4Address.getByName(address), port);
    }
}
