package kadshare.dht;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

import kadshare.model.NodeId;

/**
 * One Kademlia bucket, ordered from least to most recently confirmed contact.
 *
 * <p>The lock only protects this bucket's LRU state. Network health checks must
 * happen in {@link RoutingTable}, after this lock has been released.</p>
 */
public final class KBucket {
    public enum Update {
        INSERTED,
        REFRESHED,
        FULL
    }

    private final int capacity;
    private final ReentrantLock lock = new ReentrantLock();
    private final LinkedHashMap<NodeId, Contact> contacts = new LinkedHashMap<>();

    public KBucket(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.capacity = capacity;
    }

    /**
     * Records a directly confirmed contact. Existing contacts move to the most
     * recent position and their endpoint is updated. A full bucket is unchanged.
     */
    public Update observe(Contact contact) {
        Objects.requireNonNull(contact, "contact must not be null");

        lock.lock();
        try {
            if (contacts.containsKey(contact.nodeId())) {
                contacts.remove(contact.nodeId());
                contacts.put(contact.nodeId(), contact);
                return Update.REFRESHED;
            }
            if (contacts.size() == capacity) {
                //
                return Update.FULL;
            }
            contacts.put(contact.nodeId(), contact);
            return Update.INSERTED;
        } finally {
            lock.unlock();
        }
    }

    /** Returns the least recently confirmed contact, or {@code null} if empty. */
    public Contact oldestContact() {
        lock.lock();
        try {
            return contacts.isEmpty() ? null : contacts.entrySet().iterator().next().getValue();
        } finally {
            lock.unlock();
        }
    }

    /** Returns a stable LRU snapshot without retaining the bucket lock. */
    public List<Contact> snapshot() {
        lock.lock();
        try {
            return List.copyOf(contacts.values());
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return contacts.size();
        } finally {
            lock.unlock();
        }
    }

    public boolean replaceOldestIfUnchanged(Contact expectedOldest,Contact replacement) 
    {
        Objects.requireNonNull(expectedOldest, "expectedOldest must not be null");
        Objects.requireNonNull(replacement, "replacement must not be null");

        lock.lock();
        try {
            if (contacts.size() != capacity) {
                return false;
            }

            Contact currentOldest =
                    contacts.entrySet().iterator().next().getValue();

            if (!currentOldest.equals(expectedOldest)) {
                return false;
            }

            if (contacts.containsKey(replacement.nodeId())) {
                return false;
            }

            contacts.remove(expectedOldest.nodeId());
            contacts.put(replacement.nodeId(), replacement);
            return true;
        } finally {
            lock.unlock();
        }
    }
}
