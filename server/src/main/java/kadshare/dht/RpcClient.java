package kadshare.dht;

import java.io.IOException;
import java.net.Inet4Address;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpResponseHandler;
import kadshare.protocol.udp.UdpTransport;

public final class RpcClient implements KdpResponseHandler {
    private final NodeId localNodeId;
    private final UdpTransport transport;
    private final int rpcTimeoutMs;
    private final int rpcMaxRetries;
    private final ConcurrentHashMap<Long, PendingRpc> pending = new ConcurrentHashMap<>();

    public RpcClient(NodeConfig config, NodeId localNodeId, UdpTransport transport) {
        Objects.requireNonNull(config, "config must not be null");
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId must not be null");
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.rpcTimeoutMs = config.rpcTimeoutMs();
        this.rpcMaxRetries = config.rpcMaxRetries();
    }

    private PendingRpc registerPendingRpc(
            Contact peer,
            KdpMessageType requestType,
            KdpMessageType expectedResponseType,
            byte[] payload) {
        Objects.requireNonNull(peer, "peer must not be null");
        Objects.requireNonNull(requestType, "requestType must not be null");
        Objects.requireNonNull(expectedResponseType, "expectedResponseType must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        if (peer.nodeId().equals(localNodeId)) {
            throw new IllegalArgumentException("cannot send RPC to the local node");
        }

        CompletableFuture<KdpFrame> completion = new CompletableFuture<>();

        while (true) {
            long rpcId = ThreadLocalRandom.current().nextLong();
            KdpFrame requestFrame = new KdpFrame(requestType, rpcId, localNodeId, payload);

            PendingRpc request = new PendingRpc(
                    rpcId,
                    peer,
                    expectedResponseType,
                    requestFrame,
                    completion);

            if (pending.putIfAbsent(rpcId, request) == null) {
                return request;
            }
        }
    }

    @Override
    public void onResponse(KdpFrame frame, Inet4Address sourceAddress, int sourcePort) {
        Objects.requireNonNull(frame, "frame must not be null");
        Objects.requireNonNull(sourceAddress, "sourceAddress must not be null");

        PendingRpc request = pending.get(frame.rpcId());
        if (request == null) {
            return;
        }

        Contact expectedPeer = request.expectedPeer();
        if (frame.type() != request.expectedResponseType()
                || !frame.senderId().equals(expectedPeer.nodeId())
                || !sourceAddress.equals(expectedPeer.address())
                || sourcePort != expectedPeer.udpPort()) {
            return;
        }

        if (pending.remove(frame.rpcId(), request)) {
            request.completion().complete(frame);
        }
    }

    public CompletableFuture<Void> ping(Contact peer) {
        PendingRpc request = registerPendingRpc(
                peer,
                KdpMessageType.PING,
                KdpMessageType.PONG,
                new byte[0]);

        send(request);
        if (!request.completion().isDone()) {
            startTimeoutRetryLoop(request);
        }

        return request.completion().thenApply(ignored -> null);
    }

    private void send(PendingRpc request) {
        try {
            transport.send(
                    request.requestFrame(),
                    request.expectedPeer().address(),
                    request.expectedPeer().udpPort());
        } catch (IOException | RuntimeException exception) {
            fail(request, exception);
        }
    }

    private void startTimeoutRetryLoop(PendingRpc request) {
        Thread.ofVirtual()
                .name("kdp-rpc-timeout-" + request.rpcId())
                .start(() -> {
                    for (int retry = 0; retry <= rpcMaxRetries; retry++) {
                        try {
                            Thread.sleep(rpcTimeoutMs);
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                            return;
                        }

                        if (request.completion().isDone()) {
                            return;
                        }

                        if (retry == rpcMaxRetries) {
                            fail(request, new TimeoutException(
                                    "KDP RPC timed out after "
                                            + (rpcMaxRetries + 1) + " attempt(s)"));
                            return;
                        }

                        send(request);
                    }
                });
    }

    private void fail(PendingRpc request, Throwable failure) {
        if (pending.remove(request.rpcId(), request)) {
            request.completion().completeExceptionally(failure);
        }
    }
    
    private record PendingRpc(
            long rpcId,
            Contact expectedPeer,
            KdpMessageType expectedResponseType,
            KdpFrame requestFrame,
            CompletableFuture<KdpFrame> completion
    ) {}
}
