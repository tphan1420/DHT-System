package kadshare.dht;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;

/** Owns create/join orchestration; transport and RPC remain owned by the application. */
public final class DhtNode implements AutoCloseable {
    public enum State { STARTING, JOINING, JOINED, DISCONNECTED, STOPPING }

    private final NodeConfig.NodeMode mode;
    private final NodeId localId;
    private final RoutingTable routing;
    private final RpcClient rpc;
    private final LookupEngine lookup;
    private final List<Bootstrap> bootstraps;
    private volatile State state = State.STARTING;
    private Thread joinWorker;
    private final ProviderRepublisher republisher;

    public DhtNode(NodeConfig config, NodeId localId, RoutingTable routing,
            RpcClient rpc, LookupEngine lookup) {
        this(config, localId, routing, rpc, lookup, null);
    }

    public DhtNode(NodeConfig config, NodeId localId, RoutingTable routing,
            RpcClient rpc, LookupEngine lookup, ProviderRepublisher republisher) {
        this.mode = Objects.requireNonNull(config).mode();
        this.localId = Objects.requireNonNull(localId);
        this.routing = Objects.requireNonNull(routing);
        this.rpc = Objects.requireNonNull(rpc);
        this.lookup = Objects.requireNonNull(lookup);
        this.republisher = republisher;
        this.bootstraps = mode == NodeConfig.NodeMode.JOIN ? parseBootstraps(config.bootstrap()) : List.of();
    }

    /** Call once, after the UDP transport is listening. */
    public synchronized void start() {
        if (state != State.STARTING) {
            throw new IllegalStateException("DHT node can only start once");
        }
        if (mode == NodeConfig.NodeMode.CREATE) {
            transition(State.JOINED);
        } else {
            transition(State.JOINING);
            joinWorker = Thread.ofVirtual().name("kadshare-join").start(this::joinLoop);
        }
        if (republisher != null) {
            republisher.start(() -> state == State.JOINED);
        }
    }

    public State state() {
        return state;
    }

    private void joinLoop() {
        int retrySeconds = 2;
        try {
            while (!Thread.currentThread().isInterrupted()) {
                transition(State.JOINING);
                if (tryJoin()) {
                    transition(State.JOINED);
                    return;
                }
                transition(State.DISCONNECTED);
                Thread.sleep(retrySeconds * 1_000L);
                retrySeconds = Math.min(30, retrySeconds * 2);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            if (state != State.JOINED) {
                transition(State.DISCONNECTED);
            }
        }
    }

    private boolean tryJoin() throws InterruptedException {
        for (Bootstrap bootstrap : bootstraps) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Join interrupted");
            }
            try {
                Contact peer = rpc.discover(resolveIpv4(bootstrap.host()), bootstrap.port());
                routing.observe(peer);
                // Discovery alone is insufficient: require a successful FIND_NODE response too.
                if (!lookup.findClosest(localId).isEmpty()) {
                    return true;
                }
            } catch (IOException | TimeoutException | KdpRemoteException exception) {
                System.out.println("Bootstrap " + bootstrap.host() + ":" + bootstrap.port()
                        + " failed: " + exception.getMessage());
            }
        }
        return false;
    }

    private synchronized void transition(State next) {
        // A late reply must not move the node out of STOPPING during shutdown.
        if (state != State.STOPPING && state != next) {
            state = next;
            System.out.println("DHT state: " + next);
        }
    }

    @Override
    public void close() {
        Thread worker;
        synchronized (this) {
            state = State.STOPPING;
            worker = joinWorker;
            if (worker != null) {
                worker.interrupt();
            }
        }
        if (republisher != null) {
            republisher.close();
        }
        // Join outside the monitor: the worker needs it to finish its final transition.
        if (worker != null) {
            try {
                worker.join();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static Inet4Address resolveIpv4(String host) throws IOException {
        for (InetAddress address : InetAddress.getAllByName(host)) {
            if (address instanceof Inet4Address ipv4) {
                return ipv4;
            }
        }
        throw new IOException("Bootstrap has no IPv4 address: " + host);
    }

    private static List<Bootstrap> parseBootstraps(String value) {
        List<Bootstrap> result = new ArrayList<>();
        for (String entry : value.split(",", -1)) {
            String[] parts = entry.trim().split(":", -1);
            if (parts.length != 2 || parts[0].isBlank()) {
                throw new IllegalArgumentException("Bootstrap must be host:port: " + entry);
            }
            int port;
            try {
                port = Integer.parseInt(parts[1]);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("Invalid bootstrap port: " + entry, exception);
            }
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException("Invalid bootstrap port: " + entry);
            }
            result.add(new Bootstrap(parts[0], port));
        }
        return List.copyOf(result);
    }

    private record Bootstrap(String host, int port) {}
}
