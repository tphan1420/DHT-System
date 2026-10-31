package kadshare.protocol.udp;

import java.io.IOException;
import java.net.Inet4Address;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

import kadshare.model.NodeId;

/** Dispatches each accepted frame on a virtual thread, with independent request/response admission. */
public final class RpcDispatcher implements AutoCloseable {
    private final NodeId localNodeId;
    private final UdpTransport transport;
    private final KdpRequestHandler requestHandler;
    private final Semaphore requestSlots;
    private final Semaphore responseSlots;
    private final ExecutorService tasks = Executors.newVirtualThreadPerTaskExecutor();
    private volatile KdpResponseHandler responseHandler;

    public RpcDispatcher(NodeId localNodeId, UdpTransport transport,
            KdpRequestHandler requestHandler, int maxHandlers) {
        if (maxHandlers < 1) {
            throw new IllegalArgumentException("maxHandlers must be positive");
        }
        this.localNodeId = Objects.requireNonNull(localNodeId);
        this.transport = Objects.requireNonNull(transport);
        this.requestHandler = Objects.requireNonNull(requestHandler);
        requestSlots = new Semaphore(maxHandlers);
        responseSlots = new Semaphore(maxHandlers);
    }

    public void setResponseHandler(KdpResponseHandler handler) {
        responseHandler = Objects.requireNonNull(handler);
    }

    public void dispatch(KdpFrame frame, Inet4Address address, int port) {
        if (frame.senderId().equals(localNodeId)) {
            return;
        }
        boolean request = frame.type().isRequest();
        Semaphore slots = request ? requestSlots : responseSlots;
        if (!slots.tryAcquire()) {
            return;
        }
        try {
            tasks.execute(() -> handle(frame, address, port, request, slots));
        } catch (RejectedExecutionException exception) {
            slots.release();
        }
    }

    private void handle(KdpFrame frame, Inet4Address address, int port,
            boolean request, Semaphore slots) {
        KdpFrame reply = null;
        try {
            if (tasks.isShutdown()) {
                return;
            }
            if (request) {
                reply = requestHandler.onRequest(frame, address, port);
            } else if (validResponse(frame)) {
                KdpResponseHandler handler = responseHandler;
                if (handler != null) {
                    handler.onResponse(frame, address, port);
                }
            }
        } catch (RuntimeException exception) {
            // One failing handler must not terminate the receiver or another task.
        } finally {
            slots.release();
        }
        // Handler admission never remains held while sending a datagram.
        if (reply != null && !tasks.isShutdown()) {
            try {
                transport.send(reply, address, port);
            } catch (IOException | RuntimeException exception) {
                // Shutdown or an unreachable requester only loses this response.
            }
        }
    }

    private boolean validResponse(KdpFrame frame) {
        if (frame.type() == KdpMessageType.PONG) {
            return frame.payload().length == 0;
        }
        if (frame.type() == KdpMessageType.ERROR) {
            byte[] payload = frame.payload();
            return payload.length == 1
                    && KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0])) != KdpStatus.OK;
        }
        return true;
    }

    @Override
    public void close() {
        tasks.shutdownNow();
    }
}
