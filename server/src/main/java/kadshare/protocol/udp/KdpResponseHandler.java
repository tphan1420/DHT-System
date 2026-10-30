package kadshare.protocol.udp;

import java.net.Inet4Address;

/**
 * Receives a decoded KDP response together with its UDP source endpoint.
 * Invoked on a dispatcher virtual thread: implementations must return promptly and must
 * not run caller callbacks or wait for network/disk I/O here.
 */
public interface KdpResponseHandler {
    void onResponse(KdpFrame frame, Inet4Address sourceAddress, int sourcePort);
}
