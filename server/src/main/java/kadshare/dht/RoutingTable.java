package kadshare.dht;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicIntegerArray;
import kadshare.model.NodeId;

public final class RoutingTable implements AutoCloseable {
    public static final int BUCKET_COUNT = 256;

    private final NodeId localNodeId;
    private final KBucket[] buckets;
    private volatile RpcClient rpcClient;
    private final ExecutorService probes = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicIntegerArray probing = new AtomicIntegerArray(BUCKET_COUNT);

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
        KBucket.Update result = buckets[index].observe(contact);
        if (result == KBucket.Update.FULL && rpcClient != null) {
            pingOldest(index, contact);
        }
        return result;
    }

    /** Wire after RpcClient creation, before accepting traffic. */
    public synchronized void enableProbing(RpcClient rpcClient) {
        if (this.rpcClient != null || probes.isShutdown()) {
            throw new IllegalStateException("Routing probes can only be enabled once");
        }
        this.rpcClient = Objects.requireNonNull(rpcClient);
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
    
    static int compareXorDistance(NodeId left, NodeId right, NodeId target)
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

    private void pingOldest(int index, Contact newcomer) {
        // One outstanding probe per bucket, without blocking UDP handlers or queueing newcomers.
        if (probes.isShutdown() || !probing.compareAndSet(index, 0, 1)) {
            return;
        }
        try {
            probes.execute(() -> {
                try {
                    checkOldest(buckets[index], newcomer);
                } finally {
                    probing.set(index, 0);
                }
            });
        } catch (RejectedExecutionException exception) {
            probing.set(index, 0);
        }
    }

    private void checkOldest(KBucket bucket, Contact newcomer) {
        Contact old = bucket.probeCandidate();
        if (old == null || probes.isShutdown()) {
            return;
        }
        try {
            rpcClient.ping(old);
            if (!probes.isShutdown()) {
                bucket.finishProbe(old, newcomer, true);
            }
        } catch (TimeoutException exception) {
            if (!probes.isShutdown()) {
                bucket.finishProbe(old, newcomer, false);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (IOException | KdpRemoteException | IllegalStateException exception) {
            // Local errors, remote ERROR and shutdown do not prove a peer is dead.
        }
    }

    @Override
    public void close() {
        probes.shutdownNow();
        probes.close();
    }

    int activeProbeCount() {
        int count = 0;
        for (int index = 0; index < BUCKET_COUNT; index++) {
            count += probing.get(index);
        }
        return count;
    }
}
