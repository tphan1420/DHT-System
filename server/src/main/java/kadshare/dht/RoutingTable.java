package kadshare.dht;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import kadshare.model.NodeId;

public final class RoutingTable {
    public static final int BUCKET_COUNT = 256;

    private final NodeId localNodeId;
    private final KBucket[] buckets;

    public RoutingTable(NodeId localNodeId, int k) {
        this.localNodeId = Objects.requireNonNull(
                localNodeId, "localNodeId must not be null");

        if (k < 1) {
            throw new IllegalArgumentException("k must be positive");
        }

        this.buckets = new KBucket[BUCKET_COUNT];
        for (int index = 0; index < BUCKET_COUNT; index++) {
            buckets[index] = new KBucket(k);
        }
    }

    public int bucketIndex(NodeId peerId) {

        Objects.requireNonNull(peerId, "peerId must not be null");

        byte[] localBytes = localNodeId.toBytes();
        byte[] peerBytes = peerId.toBytes();

        for (int byteIndex = 0; byteIndex < NodeId.LENGTH_BYTES; byteIndex++) {
            int xorByte = (localBytes[byteIndex] ^ peerBytes[byteIndex]) & 0xff;

            if (xorByte != 0) {
                int highest = 31 - Integer.numberOfLeadingZeros(xorByte);
                return 256 -  (byteIndex+1)*8 + highest;
            }
        }

        throw new IllegalArgumentException(
                "a routing table cannot contain its local node ID");
    }

    public KBucket.Update observe(Contact contact) {
        Objects.requireNonNull(contact, "contact must not be null");

        int index = bucketIndex(contact.nodeId());
        return buckets[index].observe(contact);
    }
    
    public List<Contact> closestTo(NodeId target, int limit) {
        Objects.requireNonNull(target, "target must not be null");

        if (limit < 0) {
            throw new IllegalArgumentException("limit must not be negative");
        }

        List<Contact> contacts = new ArrayList<>();

        for (KBucket bucket : buckets) {
            contacts.addAll(bucket.snapshot());
        }

        contacts.sort((a,b) -> {
            return compareXorDistance(a.nodeId(), b.nodeId(), target);
        });

        int resultSize = Math.min(limit, contacts.size());
        return List.copyOf(contacts.subList(0, resultSize));
    }
    
    private static int compareXorDistance(NodeId left, NodeId right, NodeId target)
    {

        byte[] leftBytes = left.toBytes();
        byte[] rightBytes = right.toBytes();
        byte[] targetBytes = target.toBytes();

        for (int index = 0; index < NodeId.LENGTH_BYTES; index++) {
            int leftDistanceByte =
                    (leftBytes[index] ^ targetBytes[index]) & 0xff;
            int rightDistanceByte =
                    (rightBytes[index] ^ targetBytes[index]) & 0xff;

            int comparison = Integer.compare(
                    leftDistanceByte, rightDistanceByte);

            if (comparison != 0) {
                return comparison;
            }
        }

        return 0;
    }

    public List<Contact> bucketSnapshot(int bucketIndex) {
        if (bucketIndex < 0 || bucketIndex >= BUCKET_COUNT) {
            throw new IllegalArgumentException(
                    "bucketIndex must be between 0 and " + (BUCKET_COUNT - 1));
        }

        return buckets[bucketIndex].snapshot();
    }

    /** Returns a stable snapshot of every contact without retaining bucket locks. */
    public List<Contact> contactsSnapshot() {
        List<Contact> contacts = new ArrayList<>();
        for (KBucket bucket : buckets) {
            contacts.addAll(bucket.snapshot());
        }
        return List.copyOf(contacts);
    }

    public Contact oldestContactFor(NodeId candidateId) {
        int index = bucketIndex(candidateId);
        return buckets[index].oldestContact();
    }

    public boolean replaceOldestIfUnchanged(
            Contact expectedOldest,
            Contact replacement) {

        int replacementBucket = bucketIndex(replacement.nodeId());

        if (bucketIndex(expectedOldest.nodeId()) != replacementBucket) {
            return false;
        }

        return buckets[replacementBucket].replaceOldestIfUnchanged(
                expectedOldest, replacement);
    }
}
