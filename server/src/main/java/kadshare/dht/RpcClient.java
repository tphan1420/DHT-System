package kadshare.dht;

import java.io.IOException;
import java.net.Inet4Address;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.FindNodePayloadCodec;
import kadshare.protocol.udp.FindValuePayloadCodec;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpResponseHandler;
import kadshare.protocol.udp.KdpStatus;
import kadshare.protocol.udp.StorePayloadCodec;
import kadshare.protocol.udp.UdpTransport;

/** Blocking RPC API. Call from a caller-owned worker, never from the UDP receiver/handler. */
public final class RpcClient implements KdpResponseHandler, AutoCloseable {
    private final NodeId localNodeId;
    private final UdpTransport transport;
    private final int rpcTimeoutMs;
    private final int rpcMaxRetries;
    private final ConcurrentHashMap<Long, PendingRpc> pending = new ConcurrentHashMap<>();
    private final Object lifecycleLock = new Object();
    private boolean closed;

    public RpcClient(NodeConfig config, NodeId localNodeId, UdpTransport transport) {
        Objects.requireNonNull(config, "config must not be null");
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId must not be null");
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        rpcTimeoutMs = config.rpcTimeoutMs();
        rpcMaxRetries = config.rpcMaxRetries();
    }

    public void ping(Contact peer) throws IOException, TimeoutException, InterruptedException {
        request(peer, KdpMessageType.PING, KdpMessageType.PONG, new byte[0]);
    }

    public List<Contact> findNode(Contact peer, NodeId target)
            throws IOException, TimeoutException, InterruptedException {
        KdpFrame frame = request(peer, KdpMessageType.FIND_NODE, KdpMessageType.FIND_NODE_RESP,
                FindNodePayloadCodec.encodeRequest(target));
        FindNodePayloadCodec.FindNodeResponse response = FindNodePayloadCodec.decodeResponse(frame.payload());
        requireOk(response.status());
        return response.contacts();
    }

    public FindValuePayloadCodec.FindValueResponse findValue(Contact peer, NodeId key)
            throws IOException, TimeoutException, InterruptedException {
        KdpFrame frame = request(peer, KdpMessageType.FIND_VALUE, KdpMessageType.FIND_VALUE_RESP,
                FindValuePayloadCodec.encodeRequest(key));
        FindValuePayloadCodec.FindValueResponse response = FindValuePayloadCodec.decodeResponse(frame.payload());
        requireOk(response.status());
        return response;
    }

    public long store(Contact peer, NodeId key, int tcpPort, long requestedTtlSeconds)
            throws IOException, TimeoutException, InterruptedException {
        byte[] payload = StorePayloadCodec.encodeRequest(key, tcpPort, requestedTtlSeconds);
        KdpFrame frame = request(peer, KdpMessageType.STORE, KdpMessageType.STORE_RESP, payload);
        StorePayloadCodec.StoreResponse response = StorePayloadCodec.decodeResponse(frame.payload());
        requireOk(response.status());
        return response.grantedTtlSeconds();
    }

    private KdpFrame request(Contact peer, KdpMessageType type,
            KdpMessageType expectedType, byte[] payload)
            throws IOException, TimeoutException, InterruptedException {
        checkInterrupted();
        PendingRpc request = register(peer, type, expectedType, payload);
        try {
            for (long attempt = 0; attempt <= rpcMaxRetries; attempt++) {
                checkInterrupted();
                // A response or shutdown may already have removed this pending entry.
                if (pending.get(request.frame().rpcId()) == request && !request.response().isDone()) {
                    transport.send(request.frame(), peer.address(), peer.udpPort());
                }
                try {
                    KdpFrame response = request.response().get(rpcTimeoutMs, TimeUnit.MILLISECONDS);
                    if (response.type() == KdpMessageType.ERROR) {
                        throw new KdpRemoteException(errorStatus(response));
                    }
                    return response;
                } catch (TimeoutException exception) {
                    if (attempt == rpcMaxRetries) {
                        throw new TimeoutException("KDP RPC timed out after "
                                + ((long) rpcMaxRetries + 1) + " attempt(s)");
                    }
                } catch (ExecutionException exception) {
                    if (exception.getCause() instanceof IOException failure) {
                        throw failure;
                    }
                    throw new IOException("KDP RPC failed", exception.getCause());
                }
            }
            throw new IllegalStateException("RPC retry loop ended without a result");
        } finally {
            pending.remove(request.frame().rpcId(), request);
            request.response().cancel(false);
        }
    }

    private PendingRpc register(Contact peer, KdpMessageType type,
            KdpMessageType expectedType, byte[] payload) {
        Objects.requireNonNull(peer, "peer must not be null");
        if (peer.nodeId().equals(localNodeId)) {
            throw new IllegalArgumentException("cannot send RPC to the local node");
        }
        synchronized (lifecycleLock) {
            if (closed) {
                throw new IllegalStateException("RPC client is closed");
            }
            while (true) {
                long rpcId = ThreadLocalRandom.current().nextLong();
                KdpFrame frame = new KdpFrame(type, rpcId, localNodeId, payload);
                PendingRpc request = new PendingRpc(peer, expectedType, frame, new CompletableFuture<>());
                if (pending.putIfAbsent(rpcId, request) == null) {
                    return request;
                }
            }
        }
    }

    @Override
    public void onResponse(KdpFrame frame, Inet4Address sourceAddress, int sourcePort) {
        PendingRpc request = pending.get(frame.rpcId());
        if (request == null) {
            return;
        }
        Contact peer = request.peer();
        if ((frame.type() != request.expectedType() && frame.type() != KdpMessageType.ERROR)
                || !frame.senderId().equals(peer.nodeId())
                || !sourceAddress.equals(peer.address()) || sourcePort != peer.udpPort()) {
            return;
        }
        try {
            validateResponsePayload(frame);
        } catch (IllegalArgumentException exception) {
            return;
        }
        if (pending.remove(frame.rpcId(), request)) {
            request.response().complete(frame);
        }
    }

    private void validateResponsePayload(KdpFrame frame) {
        switch (frame.type()) {
            case PONG -> {
                if (frame.payload().length != 0) {
                    throw new IllegalArgumentException("PONG must have an empty payload");
                }
            }
            case FIND_NODE_RESP -> FindNodePayloadCodec.decodeResponse(frame.payload());
            case FIND_VALUE_RESP -> FindValuePayloadCodec.decodeResponse(frame.payload());
            case STORE_RESP -> StorePayloadCodec.decodeResponse(frame.payload());
            case ERROR -> errorStatus(frame);
            default -> throw new IllegalArgumentException("not a KDP response");
        }
    }

    private KdpStatus errorStatus(KdpFrame frame) {
        byte[] payload = frame.payload();
        if (payload.length != 1) {
            throw new IllegalArgumentException("ERROR must contain one status byte");
        }
        KdpStatus status = KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0]));
        if (status == KdpStatus.OK) {
            throw new IllegalArgumentException("ERROR must not contain OK");
        }
        return status;
    }

    private void requireOk(KdpStatus status) {
        if (status != KdpStatus.OK) {
            throw new KdpRemoteException(status);
        }
    }

    private void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException("KDP RPC interrupted");
        }
    }

    @Override
    public void close() {
        List<PendingRpc> requests;
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
            requests = List.copyOf(pending.values());
            pending.clear();
        }
        for (PendingRpc request : requests) {
            request.response().completeExceptionally(new IOException("RPC client is closed"));
        }
    }

    int pendingRpcCount() {
        return pending.size();
    }

    private record PendingRpc(Contact peer, KdpMessageType expectedType,
            KdpFrame frame, CompletableFuture<KdpFrame> response) {}
}
