package kadshare.protocol.udp;

import kadshare.config.NodeConfig;
import kadshare.dht.Contact;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderStore;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

public final class UdpTransport implements  AutoCloseable {
    private final NodeConfig config;
    private final NodeId nodeId;
    private final RoutingTable routingTable;
    private final ProviderStore providerStore;
    private DatagramSocket socket;
    private volatile KdpResponseHandler responseHandler;

    public UdpTransport(NodeConfig config, NodeId nodeId, RoutingTable routingTable) {
        this(config, nodeId, routingTable,
                new ProviderStore(Duration.ofSeconds(config.providerTtlSeconds())));
    }

    public UdpTransport(
            NodeConfig config,
            NodeId nodeId,
            RoutingTable routingTable,
            ProviderStore providerStore) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.routingTable = Objects.requireNonNull(routingTable, "routingTable must not be null");
        this.providerStore = Objects.requireNonNull(providerStore, "providerStore must not be null");
    }

    public void start() throws SocketException {
        if (socket != null && !socket.isClosed()) {
            throw new IllegalStateException("UDP transport is already started");
        }

        socket = new DatagramSocket(
                new InetSocketAddress(config.bindAddress(), config.udpPort()));

        Thread.ofPlatform()
                .name("kdp-udp-receiver")
                .start(this::receiveLoop);
    }

    private void receiveLoop() {
        if (socket == null) {
            throw new IllegalStateException("UDP transport is not started");
        }

        while (!socket.isClosed()) {
            byte[] data = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket packet = new DatagramPacket(data, data.length);

            try {
                socket.receive(packet);
            } catch (SocketException exception) {
                return;
            } catch (IOException exception) {
                continue;
            }

            if (packet.getLength() > KdpFrameCodec.MAX_DATAGRAM_LENGTH) {
                continue;
            }

            try {
                KdpFrame frame = KdpFrameCodec.decode(packet.getData(), packet.getLength());
                handleFrame(frame, packet);
            } catch (IllegalArgumentException exception) {
                // Drop malformed datagrams; the node continues serving later packets.
            }
        }
    }

    public void send(KdpFrame frame, Inet4Address address, int port) throws IOException {
        Objects.requireNonNull(frame, "frame must not be null");
        Objects.requireNonNull(address, "address must not be null");

        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("port must be between 1 and 65535");
        }

        DatagramSocket currentSocket = socket;
        if (currentSocket == null || currentSocket.isClosed()) {
            throw new IllegalStateException("UDP transport is not started");
        }

        byte[] data = KdpFrameCodec.encode(frame);
        DatagramPacket packet = new DatagramPacket(data, data.length, address, port);
        currentSocket.send(packet);
    }

    private void handleFrame(KdpFrame frame, DatagramPacket packet){
        switch (frame.type()) {
            case PING -> handlePing(frame, packet);
            case FIND_NODE -> handleFindNode(frame, packet);
            case FIND_VALUE -> handleFindValue(frame, packet);
            case STORE -> handleStore(frame, packet);
            case PONG, FIND_NODE_RESP, FIND_VALUE_RESP, STORE_RESP, ERROR -> handleResponse(frame, packet);
        }
    }

    private void handlePing(KdpFrame frame, DatagramPacket packet) {
        if (    frame.payload().length != 0
                || frame.senderId().equals(nodeId)) {
            return;
        }

        updateRoutingTable(frame, packet);

        KdpFrame pong = new KdpFrame(KdpMessageType.PONG,frame.rpcId(),nodeId, new byte[0]);

        byte[] data = KdpFrameCodec.encode(pong);
        DatagramPacket reply = new DatagramPacket(data, data.length, packet.getAddress(), packet.getPort());

        try {
            socket.send(reply);
        } catch (IOException exception) {
            // The requester may have disappeared; keep serving later packets.
        }
    }

    private void handleFindNode(KdpFrame frame, DatagramPacket packet) {
        if (frame.senderId().equals(nodeId)
                || !(packet.getAddress() instanceof Inet4Address sourceAddress)) {
            return;
        }

        NodeId target;
        try {
            target = FindNodePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            sendError(frame.rpcId(), sourceAddress, packet.getPort(), KdpStatus.BAD_REQUEST);
            return;
        }

        updateRoutingTable(frame, packet);

        int limit = Math.min(config.dhtK(), FindNodePayloadCodec.MAX_CONTACTS);
        List<Contact> contacts = routingTable.closestTo(target, limit + 1).stream()
                .filter(contact -> !contact.nodeId().equals(frame.senderId()))
                .limit(limit)
                .toList();

        KdpFrame response = new KdpFrame(
                KdpMessageType.FIND_NODE_RESP,
                frame.rpcId(),
                nodeId,
                FindNodePayloadCodec.encodeResponse(contacts));
        sendResponse(response, sourceAddress, packet.getPort());
    }

    private void handleFindValue(KdpFrame frame, DatagramPacket packet) {
        if (frame.senderId().equals(nodeId)
                || !(packet.getAddress() instanceof Inet4Address sourceAddress)) {
            return;
        }

        NodeId key;
        try {
            key = FindValuePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            sendError(frame.rpcId(), sourceAddress, packet.getPort(), KdpStatus.BAD_REQUEST);
            return;
        }

        updateRoutingTable(frame, packet);

        int limit = Math.min(config.dhtK(), FindValuePayloadCodec.MAX_ENTRIES);
        List<ProviderEntry> providers = providerStore.find(key, limit);
        byte[] payload;
        if (!providers.isEmpty()) {
            payload = FindValuePayloadCodec.encodeProviders(providers);
        } else {
            List<Contact> contacts = routingTable.closestTo(key, limit + 1).stream()
                    .filter(contact -> !contact.nodeId().equals(frame.senderId()))
                    .limit(limit)
                    .toList();
            payload = FindValuePayloadCodec.encodeContacts(contacts);
        }

        KdpFrame response = new KdpFrame(
                KdpMessageType.FIND_VALUE_RESP,
                frame.rpcId(),
                nodeId,
                payload);
        sendResponse(response, sourceAddress, packet.getPort());
    }

    private void handleStore(KdpFrame frame, DatagramPacket packet) {
        if (frame.senderId().equals(nodeId)
                || !(packet.getAddress() instanceof Inet4Address sourceAddress)) {
            return;
        }

        StorePayloadCodec.StoreRequest request;
        try {
            request = StorePayloadCodec.decodeRequest(frame.payload());
        } catch (IllegalArgumentException exception) {
            sendError(frame.rpcId(), sourceAddress, packet.getPort(), KdpStatus.BAD_REQUEST);
            return;
        }

        updateRoutingTable(frame, packet);
        int grantedTtlSeconds = Math.min(request.requestedTtlSeconds(), config.providerTtlSeconds());
        ProviderEntry provider = new ProviderEntry(
                frame.senderId(), sourceAddress, request.tcpPort());
        boolean stored = providerStore.publish(
                request.key(), provider, Duration.ofSeconds(grantedTtlSeconds));
        KdpStatus status = stored ? KdpStatus.OK : KdpStatus.STORAGE_FULL;
        byte[] payload = StorePayloadCodec.encodeResponse(
                status, stored ? grantedTtlSeconds : 0);
        KdpFrame response = new KdpFrame(
                KdpMessageType.STORE_RESP, frame.rpcId(), nodeId, payload);
        sendResponse(response, sourceAddress, packet.getPort());
    }

    private void handleResponse(KdpFrame frame, DatagramPacket packet) {
        if (frame.senderId().equals(nodeId)
                || !(packet.getAddress() instanceof Inet4Address sourceAddress)) {
            return;
        }

        if (frame.type() == KdpMessageType.PONG && frame.payload().length != 0) {
            return;
        }

        if (frame.type() == KdpMessageType.ERROR && !isErrorPayload(frame.payload())) {
            return;
        }

        KdpResponseHandler handler = responseHandler;
        if (handler == null) {
            return;
        }

        try {
            handler.onResponse(frame, sourceAddress, packet.getPort());
        } catch (RuntimeException exception) {
            // A callback failure must not stop the UDP receive loop.
        }
    }

    private boolean isErrorPayload(byte[] payload) {
        if (payload.length != 1) {
            return false;
        }

        try {
            return KdpStatus.fromWireValue(Byte.toUnsignedInt(payload[0])) != KdpStatus.OK;
        } catch (IllegalArgumentException exception) {
            return false;
        }
    }

    private void sendError(long rpcId, Inet4Address address, int port, KdpStatus status) {
        KdpFrame error = new KdpFrame(
                KdpMessageType.ERROR,
                rpcId,
                nodeId,
                new byte[] {(byte) status.wireValue()});
        sendResponse(error, address, port);
    }

    private void sendResponse(KdpFrame frame, Inet4Address address, int port) {
        try {
            send(frame, address, port);
        } catch (IOException | RuntimeException exception) {
            // The requester may have disappeared; keep serving later packets.
        }
    }

    private void updateRoutingTable(KdpFrame frame, DatagramPacket packet) {
        if (!(packet.getAddress() instanceof Inet4Address sourceAddress)) {
            return;
        }

        Contact contact = new Contact(frame.senderId(), sourceAddress, packet.getPort());
        routingTable.observe(contact);
    }

    @Override 
    public void close(){
        if(socket != null) socket.close();
    }

    public void setResponseHandler(KdpResponseHandler responseHandler ){
        this.responseHandler = Objects.requireNonNull( responseHandler, "responseHandler must not be null" ) ;
    }
}
