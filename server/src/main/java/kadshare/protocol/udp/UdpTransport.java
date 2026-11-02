package kadshare.protocol.udp;

import kadshare.config.NodeConfig;
import kadshare.dht.ProviderStore;
import kadshare.dht.RoutingTable;
import kadshare.dht.RpcServer;
import kadshare.model.NodeId;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.time.Duration;
import java.util.Objects;

/** Owns the UDP socket. Receiving/decoding and sending are separate from RPC handling. */
public final class UdpTransport implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(UdpTransport.class.getName());
    private final NodeConfig config;
    private final RpcDispatcher dispatcher;
    private volatile DatagramSocket socket;
    private boolean started;
    private boolean closed;

    public UdpTransport(NodeConfig config, NodeId nodeId, RoutingTable routingTable) {
        this(config, nodeId, routingTable,
                new ProviderStore(Duration.ofSeconds(config.providerTtlSeconds())));
    }

    public UdpTransport(NodeConfig config, NodeId nodeId,
            RoutingTable routingTable, ProviderStore providerStore) {
        this.config = Objects.requireNonNull(config);
        Objects.requireNonNull(nodeId);
        Objects.requireNonNull(routingTable);
        Objects.requireNonNull(providerStore);
        RpcServer handler = new RpcServer(config, nodeId, routingTable, providerStore);
        dispatcher = new RpcDispatcher(nodeId, this, handler, config.dhtMaxHandlers());
    }

    public synchronized void start() throws SocketException {
        if (started || closed) {
            throw new IllegalStateException("UDP transport cannot be started again");
        }
        DatagramSocket listener = new DatagramSocket(
                new InetSocketAddress(config.bindAddress(), config.udpPort()));
        socket = listener;
        started = true;
        try {
            Thread.ofVirtual().name("kdp-udp-receiver").start(() -> receiveLoop(listener));
        } catch (RuntimeException exception) {
            listener.close();
            dispatcher.close();
            closed = true;
            throw exception;
        }
    }

    private void receiveLoop(DatagramSocket listener) {
        while (!listener.isClosed()) {
            byte[] data = new byte[KdpFrameCodec.MAX_DATAGRAM_LENGTH + 1];
            DatagramPacket packet = new DatagramPacket(data, data.length);
            try {
                listener.receive(packet);
            } catch (SocketException exception) {
                if (!listener.isClosed()) {
                    LOG.log(System.Logger.Level.WARNING, "UDP event=LISTENER_FAILED cause=SocketException");
                }
                return;
            } catch (IOException exception) {
                LOG.log(System.Logger.Level.DEBUG, "UDP event=RECEIVE_FAILED cause="
                        + exception.getClass().getSimpleName());
                continue;
            }
            if (packet.getLength() > KdpFrameCodec.MAX_DATAGRAM_LENGTH
                    || !(packet.getAddress() instanceof Inet4Address address)) {
                LOG.log(System.Logger.Level.DEBUG, "UDP event=DROP reason=SIZE_OR_ADDRESS bytes="
                        + packet.getLength());
                continue;
            }
            try {
                KdpFrame frame = KdpFrameCodec.decode(data, packet.getLength());
                dispatcher.dispatch(frame, address, packet.getPort());
            } catch (IllegalArgumentException exception) {
                LOG.log(System.Logger.Level.DEBUG, "UDP event=DROP reason=MALFORMED peer="
                        + packet.getAddress().getHostAddress() + ":" + packet.getPort());
            }
        }
    }

    public void send(KdpFrame frame, Inet4Address address, int port) throws IOException {
        Objects.requireNonNull(frame);
        Objects.requireNonNull(address);
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("port must be between 1 and 65535");
        }
        DatagramSocket currentSocket = socket;
        if (currentSocket == null || currentSocket.isClosed()) {
            throw new IllegalStateException("UDP transport is not started");
        }
        byte[] data = KdpFrameCodec.encode(frame);
        currentSocket.send(new DatagramPacket(data, data.length, address, port));
    }

    public void setResponseHandler(KdpResponseHandler handler) {
        dispatcher.setResponseHandler(handler);
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (socket != null) {
            socket.close();
        }
        dispatcher.close();
    }
}
