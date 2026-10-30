package kadshare.protocol.udp;

import java.net.Inet4Address;

/** Creates an in-memory response. Implementations must not wait for network or disk I/O. */
@FunctionalInterface
public interface KdpRequestHandler {
    KdpFrame onRequest(KdpFrame frame, Inet4Address sourceAddress, int sourcePort);
}
