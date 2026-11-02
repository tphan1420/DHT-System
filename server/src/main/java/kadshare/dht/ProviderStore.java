package kadshare.dht;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

import kadshare.model.NodeId;

/** In-memory provider records with lazy expiration. */
public final class ProviderStore {
    public static final int MAX_PROVIDERS_PER_KEY = 50;
    public static final int MAX_KEYS = 10_000;

    private final Duration defaultTtl;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<NodeId, Map<NodeId, ProviderRecord>> records = new HashMap<>();

    public ProviderStore(Duration defaultTtl) {
        this.defaultTtl = Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        if (defaultTtl.isZero() || defaultTtl.isNegative()) {
            throw new IllegalArgumentException("defaultTtl must be positive");
        }
    }

    public boolean publish(NodeId key, ProviderEntry provider) {
        return publish(key, provider, defaultTtl);
    }

    /** Stores or refreshes one provider using a TTL already granted by this node. */
    public boolean publish(NodeId key, ProviderEntry provider, Duration ttl) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(provider, "provider must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be positive");
        }

        
        lock.lock();
        try {
            Instant now = Instant.now();
            removeExpired(now);
            Map<NodeId, ProviderRecord> byProvider = records.get(key);
            if (byProvider == null) {
                if (records.size() == MAX_KEYS) {
                    return false;
                }
                byProvider = new HashMap<>();
                records.put(key, byProvider);
            }
            if (!byProvider.containsKey(provider.nodeId())
                    && byProvider.size() == MAX_PROVIDERS_PER_KEY) {
                return false;
            }
            byProvider.put(provider.nodeId(), new ProviderRecord(provider, now.plus(ttl)));
            return true;
        } finally {
            lock.unlock();
        }
    }

    public List<ProviderEntry> find(NodeId key, int limit) {
        Objects.requireNonNull(key, "key must not be null");
        if (limit < 0) {
            throw new IllegalArgumentException("limit must not be negative");
        }

       
        lock.lock();
        try {
            Instant now = Instant.now();
            Map<NodeId, ProviderRecord> byProvider = records.get(key);
            if (byProvider == null) {
                return List.of();
            }
            byProvider.values().removeIf(record -> !record.expiresAt().isAfter(now));
            if (byProvider.isEmpty()) {
                records.remove(key);
                return List.of();
            }
            return byProvider.values().stream()
                    .limit(limit)
                    .map(ProviderRecord::entry)
                    .toList();
        } finally {
            lock.unlock();
        }
    }

    public void remove(NodeId key, NodeId providerId) {
        lock.lock();
        try {
            Map<NodeId, ProviderRecord> providers = records.get(key);
            if (providers != null) {
                providers.remove(providerId);
                if (providers.isEmpty()) {
                    records.remove(key);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    public void cleanupExpired() {
        lock.lock();
        try {
            removeExpired(Instant.now());
        } finally {
            lock.unlock();
        }
    }

    private void removeExpired(Instant now) {
        records.entrySet().removeIf(entry -> {
            entry.getValue().values().removeIf(record -> !record.expiresAt().isAfter(now));
            return entry.getValue().isEmpty();
        });
    }

    private record ProviderRecord(ProviderEntry entry, Instant expiresAt) {
    }
}
