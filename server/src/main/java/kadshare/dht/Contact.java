package kadshare.dht;

import java.net.Inet4Address;
import java.util.Objects;

import kadshare.model.NodeId;

/** A KDP peer endpoint advertised by a node. */
public record Contact(NodeId nodeId, Inet4Address address, int udpPort) {
    public Contact {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(address, "address must not be null");

        if (udpPort < 1 || udpPort > 65_535) {
            throw new IllegalArgumentException("udpPort must be between 1 and 65535");
        }
    }
}
