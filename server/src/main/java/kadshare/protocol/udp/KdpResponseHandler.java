package kadshare.protocol.udp;

import java.net.Inet4Address;

/** Receives a decoded KDP response together with its UDP source endpoint. */
public interface KdpResponseHandler {
    void onResponse(KdpFrame frame, Inet4Address sourceAddress, int sourcePort);
}
