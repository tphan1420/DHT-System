package kadshare.protocol.udp;

import kadshare.config.NodeConfig;
import kadshare.dht.Contact;
import kadshare.dht.RoutingTable;
import kadshare.model.NodeId;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.Objects;

public final class UdpTransport implements  AutoCloseable{
    private final NodeConfig config;
    private final NodeId nodeId;
    private final RoutingTable routingTable;
    private DatagramSocket socket;

    public UdpTransport(NodeConfig config, NodeId nodeId, RoutingTable routingTable) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.routingTable = Objects.requireNonNull(routingTable, "routingTable must not be null");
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
                handlePing(frame, packet);
            } catch (IllegalArgumentException exception) {
                // Drop malformed datagrams; the node continues serving later packets.
            }
        }
    }

    private void handlePing(KdpFrame frame, DatagramPacket packet) {
        if (frame.type() != KdpMessageType.PING
                || frame.payload().length != 0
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
}
