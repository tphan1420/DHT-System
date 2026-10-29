package kadshare.dht;

import kadshare.protocol.udp.KdpStatus;

/** A peer returned a KDP error response for an otherwise valid RPC. */
public final class KdpRemoteException extends RuntimeException {
    private final KdpStatus status;

    public KdpRemoteException(KdpStatus status) {
        super("peer returned KDP status " + status);
        this.status = status;
    }

    public KdpStatus status() {
        return status;
    }
}
