package kadshare.dht;

import java.net.Inet4Address;
import java.util.Objects;

import kadshare.model.NodeId;

/** A peer that has a verified complete copy of a file and serves it over TCP. */
public record ProviderEntry(NodeId nodeId, Inet4Address address, int tcpPort) {
    public ProviderEntry {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(address, "address must not be null");
        if (tcpPort < 1 || tcpPort > 65_535) {
            throw new IllegalArgumentException("tcpPort must be between 1 and 65535");
        }
    }
}
