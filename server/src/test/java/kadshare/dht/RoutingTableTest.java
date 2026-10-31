package kadshare.dht;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.Inet4Address;
import java.net.UnknownHostException;
import java.util.List;

import org.junit.jupiter.api.Test;

import kadshare.model.NodeId;

class RoutingTableTest {
    // Verifies XOR-distance boundary values map to the correct buckets.
    @Test
    void usesLowestAndHighestXorBitsForBucketBoundaries() {
        RoutingTable table = new RoutingTable(nodeIdWithByte(0, 0), 2);

        assertEquals(0, table.bucketIndex(nodeIdWithByte(31, 1)));
        assertEquals(255, table.bucketIndex(nodeIdWithByte(0, 0x80)));
        assertThrows(IllegalArgumentException.class,
                () -> table.bucketIndex(nodeIdWithByte(0, 0)));
    }

    // Verifies known peers refresh LRU order and full buckets reject new peers.
    @Test
    void refreshesKnownContactAndPreservesLruWhenBucketIsFull() throws Exception {
        RoutingTable table = new RoutingTable(nodeIdWithByte(0, 0), 2);
        Contact first = contact(nodeIdWithByte(31, 4), "127.0.0.1", 4000);
        Contact second = contact(nodeIdWithByte(31, 5), "127.0.0.2", 4000);
        Contact refreshedFirst = contact(nodeIdWithByte(31, 4), "127.0.0.3", 4000);
        Contact third = contact(nodeIdWithByte(31, 6), "127.0.0.4", 4000);

        assertEquals(KBucket.Update.INSERTED, table.observe(first));
        assertEquals(KBucket.Update.INSERTED, table.observe(second));
        assertEquals(KBucket.Update.REFRESHED, table.observe(refreshedFirst));

        assertEquals(KBucket.Update.FULL, table.observe(third));
        assertEquals(List.of(second, refreshedFirst), table.bucketSnapshot(2));
    }

    // Verifies closest contacts are ordered by unsigned XOR distance.
    @Test
    void sortsClosestContactsByUnsignedXorDistance() throws Exception {
        RoutingTable table = new RoutingTable(nodeIdWithByte(0, 0), 4);
        Contact distanceTwo = contact(nodeIdWithByte(31, 2), "127.0.0.2", 4000);
        Contact distanceOne = contact(nodeIdWithByte(31, 1), "127.0.0.1", 4000);
        table.observe(distanceTwo);
        table.observe(distanceOne);

        assertEquals(List.of(distanceOne, distanceTwo),
                table.closestTo(nodeIdWithByte(0, 0), 2));
    }

    // Verifies invalid routing-table arguments are rejected.
    @Test
    void rejectsInvalidConstructorAndQueryArguments() {
        NodeId localId = nodeIdWithByte(0, 0);
        RoutingTable table = new RoutingTable(localId, 1);

        assertThrows(IllegalArgumentException.class, () -> new RoutingTable(localId, 0));
        assertThrows(IllegalArgumentException.class,
                () -> table.closestTo(localId, -1));
        assertThrows(IllegalArgumentException.class,
                () -> table.bucketSnapshot(-1));
        assertThrows(IllegalArgumentException.class,
                () -> table.bucketSnapshot(RoutingTable.BUCKET_COUNT));
    }

    private static NodeId nodeIdWithByte(int index, int value) {
        byte[] bytes = new byte[NodeId.LENGTH_BYTES];
        bytes[index] = (byte) value;
        return new NodeId(bytes);
    }

    private static Contact contact(NodeId nodeId, String address, int port)
            throws UnknownHostException {
        return new Contact(nodeId, (Inet4Address) Inet4Address.getByName(address), port);
    }
}
