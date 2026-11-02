package kadshare.protocol.tcp;

import kadshare.config.NodeConfig;
import kadshare.storage.ManifestStore;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Semaphore;

public final class TcpServer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(TcpServer.class.getName());
    private final InetSocketAddress address;
    private final KtpRequestHandler handler;
    private final int readTimeoutMs;
    private final Semaphore inbound;
    private final Object lifecycle = new Object();
    private final Set<Socket> connections = new HashSet<>();
    private ServerSocket listener;
    private Thread acceptor;
    private boolean started;
    private volatile boolean closed;

    public TcpServer(NodeConfig config, ManifestStore manifests,
                     ChunkStore chunks, FileCommitService commits) {
        this(new InetSocketAddress(Objects.requireNonNull(config, "config").bindAddress(),
                config.tcpPort()), manifests, chunks, commits,
                config.maxInboundTransfers(), config.tcpReadTimeoutMs());
    }

    TcpServer(InetSocketAddress address, ManifestStore manifests,
              ChunkStore chunks, FileCommitService commits, int maxConnections, int readTimeoutMs) {
        this.address = Objects.requireNonNull(address, "address");
        this.handler = new KtpRequestHandler(manifests, chunks, commits);
        if (maxConnections < 1 || readTimeoutMs < 1) {
            throw new IllegalArgumentException("Connection limit and timeout must be positive");
        }
        this.inbound = new Semaphore(maxConnections);
        this.readTimeoutMs = readTimeoutMs;
    }

    public void start() throws IOException {
        synchronized (lifecycle) {
            if (started || closed) {
                throw new IllegalStateException("TCP server cannot be started again");
            }
            started = true;
        }
        ServerSocket opened = new ServerSocket();
        try {
            opened.bind(address);
            opened.setSoTimeout(200);
            synchronized (lifecycle) {
                if (closed) {
                    throw new IOException("TCP server closed during startup");
                }
                listener = opened;
                acceptor = Thread.ofPlatform().name("ktp-tcp-acceptor")
                        .unstarted(() -> acceptLoop(opened));
                acceptor.start();
            }
        } catch (IOException | RuntimeException | Error exception) {
            closeQuietly(opened);
            close();
            throw exception;
        }
    }

    private void acceptLoop(ServerSocket server) {
        try {
            while (!closed) {
                try {
                    dispatch(server.accept());
                } catch (SocketTimeoutException exception) {
                }
            }
        } catch (IOException exception) {
            if (!closed) {
                System.err.println("KTP listener stopped: " + exception.getMessage());
            }
        } finally {
            closeQuietly(server);
            close();
        }
    }

    private void dispatch(Socket socket) {
        if (!inbound.tryAcquire()) {
            closeQuietly(socket);
            LOG.log(System.Logger.Level.DEBUG, "TCP event=DROP reason=CAPACITY peer="
                    + socket.getRemoteSocketAddress());
            return;
        }
        boolean registered;
        synchronized (lifecycle) {
            registered = !closed;
            if (registered) {
                connections.add(socket);
            }
        }
        if (!registered) {
            inbound.release();
            closeQuietly(socket);
            return;
        }
        try {
            Thread.ofVirtual().name("ktp-tcp-handler").start(() -> serve(socket));
        } catch (RuntimeException | Error exception) {
            release(socket);
            closeQuietly(socket);
            close();
            throw exception;
        }
    }

    private void serve(Socket socket) {
        IOException connectionFailure = null;
        try (socket) {
            socket.setSoTimeout(readTimeoutMs);
            handler.handle(socket.getInputStream(), socket.getOutputStream());
            socket.getOutputStream().flush();
        } catch (IOException exception) {
            connectionFailure = exception;
        } finally {
            release(socket);
        }
        if (connectionFailure != null) {
            LOG.log(System.Logger.Level.DEBUG, "TCP event=CONNECTION_FAILED peer="
                    + socket.getRemoteSocketAddress() + " cause=" + connectionFailure.getClass().getSimpleName());
        }
    }

    private void release(Socket socket) {
        synchronized (lifecycle) {
            inbound.release();
            connections.remove(socket);
        }
    }

    public int localPort() {
        synchronized (lifecycle) {
            if (listener == null) {
                throw new IllegalStateException("TCP server has not bound a port");
            }
            return listener.getLocalPort();
        }
    }

    int activeConnectionCount() {
        synchronized (lifecycle) {
            return connections.size();
        }
    }

    @Override
    public void close() {
        Thread accepting;
        ArrayList<Socket> active;
        synchronized (lifecycle) {
            if (closed) {
                return;
            }
            closed = true;
            accepting = acceptor;
            active = new ArrayList<>(connections);
        }
        for (Socket socket : active) {
            closeQuietly(socket);
        }
        if (accepting != null && accepting != Thread.currentThread()) {
            boolean interrupted = false;
            while (accepting.isAlive()) {
                try {
                    accepting.join();
                } catch (InterruptedException exception) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void closeQuietly(AutoCloseable resource) {
        try {
            resource.close();
        } catch (Exception exception) {
        }
    }
}
