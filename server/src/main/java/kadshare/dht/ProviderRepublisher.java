package kadshare.dht;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.NodeId;

/** One worker republishes all verified files after each fixed delay, without locks during I/O. */
public final class ProviderRepublisher implements AutoCloseable {
    private final NodeConfig config;
    private final LocalKeySource keys;
    private final ProviderStore providers;
    private final ProviderEntry local;
    private final LookupEngine lookup;
    private final RpcClient rpc;
    private Thread worker;
    private boolean closed;

    public ProviderRepublisher(NodeConfig config, LocalKeySource keys, ProviderStore providers,
            ProviderEntry local, LookupEngine lookup, RpcClient rpc) {
        this.config = Objects.requireNonNull(config);
        this.keys = Objects.requireNonNull(keys);
        this.providers = Objects.requireNonNull(providers);
        this.local = Objects.requireNonNull(local);
        this.lookup = Objects.requireNonNull(lookup);
        this.rpc = Objects.requireNonNull(rpc);
    }

    public synchronized void start(BooleanSupplier joined) {
        Objects.requireNonNull(joined);
        if (closed || worker != null) {
            throw new IllegalStateException("Republisher can only start once");
        }
        worker = Thread.ofVirtual().name("kadshare-republish").start(() -> run(joined));
    }

    private void run(BooleanSupplier joined) {
        Set<FileId> previous = Set.of();
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Thread.sleep(Duration.ofSeconds(config.providerRepublishSeconds()));
                try {
                    Set<FileId> current = Set.copyOf(keys.verifiedCompleteKeys());
                    for (FileId removed : previous) {
                        if (!current.contains(removed)) {
                            providers.remove(new NodeId(removed.toBytes()), local.nodeId());
                        }
                    }
                    previous = current;
                    providers.cleanupExpired();
                    if (joined.getAsBoolean()) {
                        for (FileId key : current) {
                            if (Thread.interrupted()) {
                                throw new InterruptedException();
                            }
                            publish(key, joined);
                        }
                    }
                } catch (RuntimeException exception) {
                    System.err.println("Provider republish failed: " + exception.getMessage());
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private void publish(FileId fileId, BooleanSupplier joined) throws InterruptedException {
        NodeId key = new NodeId(fileId.toBytes());
        if (!keys.verifiedCompleteKeys().contains(fileId) || !joined.getAsBoolean()) {
            return;
        }
        providers.publish(key, local, Duration.ofSeconds(config.providerTtlSeconds()));
        List<Contact> peers;
        try {
            peers = lookup.findClosest(key);
        } catch (LookupTimeoutException exception) {
            peers = exception.partialContacts();
        } catch (IOException | TimeoutException exception) {
            return;
        }
        for (Contact peer : peers.stream().limit(config.dhtK()).toList()) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (!joined.getAsBoolean() || !keys.verifiedCompleteKeys().contains(fileId)) {
                break;
            }
            try {
                rpc.store(peer, key, config.tcpPort(), config.providerTtlSeconds());
            } catch (IOException | TimeoutException | KdpRemoteException exception) {
                // One unavailable/full peer must not prevent publication to the others.
            }
        }
    }

    @Override
    public void close() {
        Thread stopping;
        synchronized (this) {
            closed = true;
            stopping = worker;
            if (stopping != null) {
                stopping.interrupt();
            }
        }
        if (stopping != null) {
            try {
                stopping.join();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
