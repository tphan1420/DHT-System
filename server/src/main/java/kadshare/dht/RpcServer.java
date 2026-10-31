package kadshare.dht;

import java.net.Inet4Address;
import java.time.Duration;
import java.util.List;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.FindNodePayloadCodec;
import kadshare.protocol.udp.FindValuePayloadCodec;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.KdpRequestHandler;
import kadshare.protocol.udp.KdpStatus;
import kadshare.protocol.udp.StorePayloadCodec;

/** Handles inbound KDP requests using local state; the dispatcher sends the returned frame. */
public final class RpcServer implements KdpRequestHandler {
    private final NodeConfig config;
    private final NodeId nodeId;
    private final RoutingTable routingTable;
    private final ProviderStore providerStore;

    public RpcServer(NodeConfig config, NodeId nodeId,
            RoutingTable routingTable, ProviderStore providerStore) {
        this.config = config;
        this.nodeId = nodeId;
        this.routingTable = routingTable;
        this.providerStore = providerStore;
    }

    @Override
    public KdpFrame onRequest(KdpFrame frame, Inet4Address sourceAddress, int sourcePort) {
        return switch (frame.type()) {
            case PING -> ping(frame, sourceAddress, sourcePort);
            case FIND_NODE -> findNode(frame, sourceAddress, sourcePort);
            case FIND_VALUE -> findValue(frame, sourceAddress, sourcePort);
            case STORE -> store(frame, sourceAddress, sourcePort);
            default -> throw new IllegalArgumentException("not a KDP request");
        };
    }

    private KdpFrame ping(KdpFrame frame, Inet4Address address, int port) {
        if (frame.payload().length != 0) {
            return error(frame, KdpStatus.BAD_REQUEST);
        }
        observe(frame, address, port);
        return response(frame, KdpMessageType.PONG, new byte[0]);
    }

    private KdpFrame findNode(KdpFrame frame, Inet4Address address, int port) {
        NodeId target;
        try {
            target = FindNodePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            return error(frame, KdpStatus.BAD_REQUEST);
        }
        observe(frame, address, port);
        int limit = Math.min(config.dhtK(), FindNodePayloadCodec.MAX_CONTACTS);
        List<Contact> contacts = closest(target, frame.senderId(), limit);
        return response(frame, KdpMessageType.FIND_NODE_RESP, FindNodePayloadCodec.encodeResponse(contacts));
    }

    private KdpFrame findValue(KdpFrame frame, Inet4Address address, int port) {
        NodeId key;
        try {
            key = FindValuePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            return error(frame, KdpStatus.BAD_REQUEST);
        }
        observe(frame, address, port);
        int limit = Math.min(config.dhtK(), FindValuePayloadCodec.MAX_ENTRIES);
        List<ProviderEntry> providers = providerStore.find(key, limit);
        byte[] payload;
        if (providers.isEmpty()) {
            payload = FindValuePayloadCodec.encodeContacts(closest(key, frame.senderId(), limit));
        } else {
            payload = FindValuePayloadCodec.encodeProviders(providers);
        }
        return response(frame, KdpMessageType.FIND_VALUE_RESP, payload);
    }

    private KdpFrame store(KdpFrame frame, Inet4Address address, int port) {
        StorePayloadCodec.StoreRequest request;
        try {
            request = StorePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            return error(frame, KdpStatus.BAD_REQUEST);
        }
        observe(frame, address, port);
        long ttl = Math.min(request.requestedTtlSeconds(), config.providerTtlSeconds());
        ProviderEntry provider = new ProviderEntry(frame.senderId(), address, request.tcpPort());
        boolean stored = providerStore.publish(request.key(), provider, Duration.ofSeconds(ttl));
        KdpStatus status = stored ? KdpStatus.OK : KdpStatus.STORAGE_FULL;
        return response(frame, KdpMessageType.STORE_RESP,
                StorePayloadCodec.encodeResponse(status, stored ? ttl : 0));
    }

    private List<Contact> closest(NodeId target, NodeId requester, int limit) {
        return routingTable.closestTo(target, limit + 1).stream()
                .filter(contact -> !contact.nodeId().equals(requester))
                .limit(limit)
                .toList();
    }

    private void observe(KdpFrame frame, Inet4Address address, int port) {
        routingTable.observe(new Contact(frame.senderId(), address, port));
    }

    private KdpFrame response(KdpFrame request, KdpMessageType type, byte[] payload) {
        return new KdpFrame(type, request.rpcId(), nodeId, payload);
    }

    private KdpFrame error(KdpFrame request, KdpStatus status) {
        return response(request, KdpMessageType.ERROR, new byte[] {(byte) status.wireValue()});
    }
}
