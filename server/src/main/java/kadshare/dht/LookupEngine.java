package kadshare.dht;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;

/** Parallel FIND_NODE slice; lookup deadline and peer failover come later. */
public final class LookupEngine {
    private final NodeId localNodeId;
    private final RoutingTable routingTable;
    private final RpcClient rpcClient;
    private final int k;
    private final int alpha;

    public LookupEngine(NodeConfig config, NodeId localNodeId,
            RoutingTable routingTable, RpcClient rpcClient) {
        this.k = Objects.requireNonNull(config, "config must not be null").dhtK();
        this.alpha = config.dhtAlpha();
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId must not be null");
        this.routingTable = Objects.requireNonNull(routingTable, "routingTable must not be null");
        this.rpcClient = Objects.requireNonNull(rpcClient, "rpcClient must not be null");
    }

    public List<Contact> findClosest(NodeId target)
            throws IOException, TimeoutException, InterruptedException {
        Objects.requireNonNull(target, "target must not be null");
        List<Contact> shortlist = routingTable.closestTo(target, k);
        Set<NodeId> queried = new HashSet<>();

        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var completed = new ExecutorCompletionService<List<Contact>>(workers);
            Map<Future<List<Contact>>, Contact> inFlight = new HashMap<>();
            try {
                while (true) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("FIND_NODE lookup interrupted");
                    }
                    for (Contact candidate : shortlist) {
                        if (inFlight.size() >= alpha) {
                            break;
                        }
                        if (queried.add(candidate.nodeId())) {
                            Future<List<Contact>> task = completed.submit(() -> rpcClient.findNode(candidate, target));
                            inFlight.put(task, candidate);
                        }
                    }
                    if (inFlight.isEmpty()) {
                        return List.copyOf(shortlist);
                    }
                    Future<List<Contact>> task = completed.take();
                    Contact peer = inFlight.remove(task);
                    List<Contact> discovered = resultOf(task);
                    routingTable.observe(peer);
                    shortlist = mergeClosest(shortlist, discovered, target);
                }
            } finally {
                // Future.cancel(true) interrupts the blocking RPC; executor close waits for its cleanup.
                for (Future<List<Contact>> task : inFlight.keySet()) {
                    task.cancel(true);
                }
            }
        }
    }

    private List<Contact> resultOf(Future<List<Contact>> task)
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
            throw new IOException("FIND_NODE task failed", cause);
        }
    }

    private List<Contact> mergeClosest(List<Contact> current, List<Contact> discovered, NodeId target) {
        Map<NodeId, Contact> contacts = new HashMap<>();
        for (Contact contact : current) {
            contacts.put(contact.nodeId(), contact);
        }
        for (Contact contact : discovered) {
            if (!contact.nodeId().equals(localNodeId)) {
                // A referral must not overwrite the endpoint we already selected for this ID.
                contacts.putIfAbsent(contact.nodeId(), contact);
            }
        }
        List<Contact> sorted = new ArrayList<>(contacts.values());
        sorted.sort((left, right) ->
                RoutingTable.compareXorDistance(left.nodeId(), right.nodeId(), target));
        return List.copyOf(sorted.subList(0, Math.min(k, sorted.size())));
    }
}
