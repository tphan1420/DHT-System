package kadshare.protocol.udp;

import java.util.Objects;

import kadshare.model.NodeId;

public record KdpFrame(KdpMessageType type, long rpcId, NodeId senderId, byte[] payload) 
{
    public KdpFrame {
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(senderId, "senderId must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        payload = payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }
}  