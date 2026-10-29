package kadshare.dht;

import java.io.IOException;
import java.net.Inet4Address;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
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
                && frame.type() != KdpMessageType.ERROR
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

        return sendAndAwait(request)
                .thenApply(this::requireSuccess)
                .thenApply(ignored -> null);
    }

    public CompletableFuture<List<Contact>> findNode(Contact peer, NodeId target) {
        Objects.requireNonNull(target, "target must not be null");

        PendingRpc request = registerPendingRpc(
                peer,
                KdpMessageType.FIND_NODE,
                KdpMessageType.FIND_NODE_RESP,
                FindNodePayloadCodec.encodeRequest(target));

        return sendAndAwait(request)
                .thenApply(this::requireSuccess)
                .thenApply(frame -> FindNodePayloadCodec.decodeResponse(frame.payload()))
                .thenApply(this::requireSuccessfulFindNodeResponse);
    }

    public CompletableFuture<FindValuePayloadCodec.FindValueResponse> findValue(
            Contact peer,
            NodeId key) {
        Objects.requireNonNull(key, "key must not be null");

        PendingRpc request = registerPendingRpc(
                peer,
                KdpMessageType.FIND_VALUE,
                KdpMessageType.FIND_VALUE_RESP,
                FindValuePayloadCodec.encodeRequest(key));

        return sendAndAwait(request)
                .thenApply(this::requireSuccess)
                .thenApply(frame -> FindValuePayloadCodec.decodeResponse(frame.payload()))
                .thenApply(this::requireSuccessfulFindValueResponse);
    }

    public CompletableFuture<Integer> store(Contact peer, NodeId key, int tcpPort, int requestedTtlSeconds) {
        PendingRpc request = registerPendingRpc(
                peer,
                KdpMessageType.STORE,
                KdpMessageType.STORE_RESP,
                StorePayloadCodec.encodeRequest(key, tcpPort, requestedTtlSeconds));

        return sendAndAwait(request)
                .thenApply(this::requireSuccess)
                .thenApply(frame -> StorePayloadCodec.decodeResponse(frame.payload()))
                .thenApply(this::requireSuccessfulStoreResponse)
                .thenApply(StorePayloadCodec.StoreResponse::grantedTtlSeconds);
    }

    private CompletableFuture<KdpFrame> sendAndAwait(PendingRpc request) {
        send(request);
        if (!request.completion().isDone()) {
            startTimeoutRetryLoop(request);
        }
        return request.completion();
    }

    private KdpFrame requireSuccess(KdpFrame response) {
        if (response.type() != KdpMessageType.ERROR) {
            return response;
        }

        byte[] payload = response.payload();
        if (payload.length != 1) {
            throw new IllegalArgumentException("KDP ERROR has an invalid payload");
        }

        KdpStatus status = KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0]));
        if (status == KdpStatus.OK) {
            throw new IllegalArgumentException("KDP ERROR must not contain OK");
        }
        throw new KdpRemoteException(status);
    }

    private List<Contact> requireSuccessfulFindNodeResponse(
        FindNodePayloadCodec.FindNodeResponse response) {
        if (response.status() != KdpStatus.OK) {
            throw new KdpRemoteException(response.status());
        }
        return response.contacts();
    }

    private FindValuePayloadCodec.FindValueResponse requireSuccessfulFindValueResponse(
            FindValuePayloadCodec.FindValueResponse response) {
        if (response.status() != KdpStatus.OK) {
            throw new KdpRemoteException(response.status());
        }
        return response;
    }

    private StorePayloadCodec.StoreResponse requireSuccessfulStoreResponse(
            StorePayloadCodec.StoreResponse response) {
        if (response.status() != KdpStatus.OK) {
            throw new KdpRemoteException(response.status());
        }
        return response;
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
