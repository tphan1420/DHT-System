package kadshare.dht;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;

/** Parallel node/provider lookup with per-peer failure handling and an overall time budget. */
public final class LookupEngine {
    private final NodeId localNodeId;
    private final RoutingTable routingTable;
    private final RpcClient rpcClient;
    private final int k;
    private final int alpha;
    private final long lookupBudgetNanos;

    public LookupEngine(NodeConfig config, NodeId localNodeId,
            RoutingTable routingTable, RpcClient rpcClient) {
        this.k = Objects.requireNonNull(config, "config must not be null").dhtK();
        this.alpha = config.dhtAlpha();
        this.lookupBudgetNanos = TimeUnit.MILLISECONDS.toNanos(config.lookupBudgetMs());
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId must not be null");
        this.routingTable = Objects.requireNonNull(routingTable, "routingTable must not be null");
        this.rpcClient = Objects.requireNonNull(rpcClient, "rpcClient must not be null");
    }

    public List<Contact> findClosest(NodeId target)
            throws IOException, TimeoutException, InterruptedException {
        return lookup(target, false).contacts();
    }

    /** Searches remote DHT peers; callers may check their local ProviderStore first. */
    public List<ProviderEntry> findProviders(NodeId key)
            throws IOException, TimeoutException, InterruptedException {
        return lookup(key, true).providers();
    }

    private LookupReply lookup(NodeId target, boolean findValue)
            throws IOException, TimeoutException, InterruptedException {
        Objects.requireNonNull(target, "target must not be null");
        long started = System.nanoTime();
        Set<NodeId> queried = new HashSet<>();
        Set<NodeId> failed = new HashSet<>();
        List<Contact> responded = new ArrayList<>();
        Map<NodeId, ProviderEntry> providers = new LinkedHashMap<>();
        List<Contact> candidates = mergeCandidates(List.of(), routingTable.contactsSnapshot(), target, failed);

        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var completed = new ExecutorCompletionService<LookupReply>(workers);
            Map<Future<LookupReply>, Contact> inFlight = new HashMap<>();
            try {
                while (true) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("DHT lookup interrupted");
                    }
                    remainingNanos(started, responded, target, providers);
                    List<Contact> shortlist = candidates.subList(0, Math.min(k, candidates.size()));
                    for (Contact candidate : shortlist) {
                        if (!providers.isEmpty() || inFlight.size() >= alpha) {
                            break;
                        }
                        if (queried.add(candidate.nodeId())) {
                            remainingNanos(started, responded, target, providers);
                            Future<LookupReply> task = completed.submit(() -> query(candidate, target, findValue));
                            inFlight.put(task, candidate);
                        }
                    }
                    long remaining = remainingNanos(started, responded, target, providers);
                    if (inFlight.isEmpty()) {
                        return new LookupReply(List.copyOf(shortlist), List.copyOf(providers.values()));
                    }
                    Future<LookupReply> task = completed.poll(remaining, TimeUnit.NANOSECONDS);
                    if (task == null) {
                        throw deadlineExceeded(responded, target, providers);
                    }
                    remainingNanos(started, responded, target, providers);
                    Contact peer = inFlight.remove(task);
                    LookupReply reply;
                    try {
                        reply = resultOf(task);
                    } catch (IOException | TimeoutException | KdpRemoteException failure) {
                        failed.add(peer.nodeId());
                        candidates = mergeCandidates(candidates, List.of(), target, failed);
                        continue;
                    }
                    remainingNanos(started, responded, target, providers);
                    responded.add(peer);
                    routingTable.observe(peer);
                    for (ProviderEntry provider : reply.providers()) {
                        providers.putIfAbsent(provider.nodeId(), provider);
                    }
                    candidates = mergeCandidates(candidates, reply.contacts(), target, failed);
                }
            } finally {
                // Future.cancel(true) interrupts the blocking RPC; executor close waits for its cleanup.
                for (Future<LookupReply> task : inFlight.keySet()) {
                    task.cancel(true);
                }
            }
        }
    }

    private LookupReply query(Contact peer, NodeId target, boolean findValue)
            throws IOException, TimeoutException, InterruptedException {
        if (findValue) {
            var response = rpcClient.findValue(peer, target);
            return new LookupReply(response.contacts(), response.providers());
        }
        return new LookupReply(rpcClient.findNode(peer, target), List.of());
    }

    private long remainingNanos(long started, List<Contact> responded, NodeId target,
            Map<NodeId, ProviderEntry> providers)
            throws LookupTimeoutException {
        long remaining = lookupBudgetNanos - (System.nanoTime() - started);
        if (remaining <= 0) {
            throw deadlineExceeded(responded, target, providers);
        }
        return remaining;
    }

    private LookupTimeoutException deadlineExceeded(List<Contact> responded, NodeId target,
            Map<NodeId, ProviderEntry> providers) {
        List<Contact> closest = new ArrayList<>(responded);
        closest.sort((left, right) ->
                RoutingTable.compareXorDistance(left.nodeId(), right.nodeId(), target));
        return new LookupTimeoutException(closest.subList(0, Math.min(k, closest.size())),
                List.copyOf(providers.values()));
    }

    private LookupReply resultOf(Future<LookupReply> task)
            throws IOException, TimeoutException, InterruptedException {
        try {
            return task.get();
        } catch (ExecutionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof IOException failure) {
                throw failure;
            }
            if (cause instanceof TimeoutException failure) {
                throw failure;
            }
            if (cause instanceof InterruptedException failure) {
                throw failure;
            }
            if (cause instanceof RuntimeException failure) {
                throw failure;
            }
            throw new IOException("DHT lookup task failed", cause);
        }
    }

    private List<Contact> mergeCandidates(List<Contact> current, List<Contact> discovered,
            NodeId target, Set<NodeId> failed) {
        Map<NodeId, Contact> contacts = new HashMap<>();
        for (Contact contact : current) {
            if (!failed.contains(contact.nodeId())) {
                contacts.put(contact.nodeId(), contact);
            }
        }
        for (Contact contact : discovered) {
            if (!contact.nodeId().equals(localNodeId) && !failed.contains(contact.nodeId())) {
                // A referral must not overwrite the endpoint we already selected for this ID.
                contacts.putIfAbsent(contact.nodeId(), contact);
            }
        }
        List<Contact> sorted = new ArrayList<>(contacts.values());
        sorted.sort((left, right) ->
                RoutingTable.compareXorDistance(left.nodeId(), right.nodeId(), target));
        // Keep farther candidates as replacements if one of the closest k fails.
        return List.copyOf(sorted);
    }

    private record LookupReply(List<Contact> contacts, List<ProviderEntry> providers) {}
}
