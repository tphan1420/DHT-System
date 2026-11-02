package kadshare.protocol.tcp;

import kadshare.model.StatusCode;

import java.io.IOException;
import java.util.Objects;

public final class KtpRemoteException extends IOException {
    private final StatusCode status;

    public KtpRemoteException(StatusCode status) {
        super("Peer returned KTP status " + Objects.requireNonNull(status, "status"));
        if (status == StatusCode.OK) {
            throw new IllegalArgumentException("OK is not a remote error");
        }
        this.status = status;
    }

    public StatusCode status() {
        return status;
    }
}
