package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.ManifestJsonCodec;
import kadshare.storage.ManifestStore;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class TcpServerTest {
    @Test
    void usesConfiguredReadTimeoutAndInboundLimit() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = free.getLocalPort();
        }
        var config = new kadshare.config.NodeConfig(kadshare.config.NodeConfig.NodeMode.CREATE,
                "127.0.0.1", 4000, port, "127.0.0.1", 8080, "", 20, 86400,
                2000, 1, 256, 3, 30000, temporary, 300, 500, 1);
        try (TcpServer server = new TcpServer(config, manifests, chunks, commits)) {
            server.start();
            try (Socket first = connect(server)) {
                first.getOutputStream().write('K');
                first.getOutputStream().flush();
                await(() -> server.activeConnectionCount() == 1);
                try (Socket rejected = connect(server)) {
                    assertClosed(rejected);
                }
                first.setSoTimeout(2000);
                assertClosed(first);
            }
            await(() -> server.activeConnectionCount() == 0);
            requestSuccess(server);
        }
    }

    @TempDir Path temporary;
    private ManifestStore manifests;
    private Manifest manifest;
    private ChunkStore chunks;
    private FileCommitService commits;

    @BeforeEach
    void setUp() throws Exception {
        manifests = new ManifestStore(temporary);
        manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256),
                0, Manifest.CHUNK_SIZE, List.of(), "empty.txt");
        manifests.put(manifest);
        chunks = new ChunkStore(temporary);
        commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        commits.commit(manifest.fileId());
    }

    private TcpServer server(int limit, int timeout) {
        return new TcpServer(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                manifests, chunks, commits, limit, timeout);
    }

    private Socket connect(TcpServer server) throws Exception {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.localPort()), 3000);
            socket.setSoTimeout(3000);
            return socket;
        } catch (Exception exception) {
            socket.close();
            throw exception;
        }
    }

    private byte[] request() throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        KtpFrameCodec.writeHeader(output, new KtpHeader(1, 77, FileId.BYTE_LENGTH));
        output.write(manifest.fileId().toBytes());
        return output.toByteArray();
    }

    private void readSuccess(Socket socket) throws Exception {
        InputStream input = socket.getInputStream();
        KtpHeader header = KtpFrameCodec.readHeader(input);
        assertEquals(0x81, header.type());
        assertEquals(77, header.requestId());
        assertEquals(0, input.read());
        assertEquals(manifest, ManifestJsonCodec.decode(input.readNBytes(header.payloadLength() - 1)));
        assertEquals(-1, input.read());
    }

    private void requestSuccess(TcpServer server) throws Exception {
        try (Socket socket = connect(server)) {
            socket.getOutputStream().write(request());
            socket.getOutputStream().flush();
            readSuccess(socket);
        }
    }

    private void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean());
    }

    private void assertClosed(Socket socket) throws Exception {
        try {
            assertEquals(-1, socket.getInputStream().read());
        } catch (SocketException exception) {
        }
    }

    @Test
    void invalidCommandLengthsCloseWithoutWaitingForBodyAndReleaseSlot() throws Exception {
        int[][] cases = {{1, 33}, {3, 35}, {4, 0}, {4, Manifest.MAX_JSON_BYTES + 1},
                {5, 35}, {5, 37 + Manifest.CHUNK_SIZE}, {6, 31}};
        try (TcpServer server = server(1, 5000)) {
            server.start();
            for (int[] invalid : cases) {
                try (Socket socket = connect(server)) {
                    socket.setSoTimeout(1500);
                    KtpFrameCodec.writeHeader(socket.getOutputStream(), new KtpHeader(invalid[0], 1, invalid[1]));
                    socket.getOutputStream().flush();
                    // No body, no shutdownOutput: only the header proves this frame is invalid.
                    assertClosed(socket);
                }
                await(() -> server.activeConnectionCount() == 0);
                requestSuccess(server);
                await(() -> server.activeConnectionCount() == 0);
            }
        }
    }

    @Test
    void servesOneResponseThenClosesConnection() throws Exception {
        try (TcpServer server = server(4, 5000)) {
            server.start();
            requestSuccess(server);
            requestSuccess(server);
        }
    }

    @Test
    void servesConcurrentRequests() throws Exception {
        try (TcpServer server = server(16, 5000);
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            server.start();
            List<Callable<Void>> tasks = java.util.stream.IntStream.range(0, 12)
                    .mapToObj(index -> (Callable<Void>) () -> {
                        requestSuccess(server);
                        return null;
                    }).toList();
            for (var result : executor.invokeAll(tasks, 5, TimeUnit.SECONDS)) {
                result.get();
            }
        }
    }

    @Test
    void malformedConnectionDoesNotStopLaterRequests() throws Exception {
        try (TcpServer server = server(4, 5000)) {
            server.start();
            try (Socket socket = connect(server)) {
                byte[] bytes = request();
                bytes[0] = 'X';
                socket.getOutputStream().write(bytes);
                socket.getOutputStream().flush();
                assertClosed(socket);
            }
            requestSuccess(server);
        }
    }

    @Test
    void truncatedConnectionReleasesSlot() throws Exception {
        try (TcpServer server = server(1, 5000)) {
            server.start();
            try (Socket socket = connect(server)) {
                socket.getOutputStream().write(new byte[] {'K', 'T'});
                socket.getOutputStream().flush();
                socket.shutdownOutput();
                assertClosed(socket);
            }
            await(() -> server.activeConnectionCount() == 0);
            requestSuccess(server);
        }
    }

    @Test
    void readTimeoutReleasesSlotAndKeepsListenerAlive() throws Exception {
        try (TcpServer server = server(1, 150)) {
            server.start();
            try (Socket socket = connect(server)) {
                socket.getOutputStream().write('K');
                socket.getOutputStream().flush();
                assertClosed(socket);
            }
            await(() -> server.activeConnectionCount() == 0);
            requestSuccess(server);
        }
    }

    @Test
    void admissionLimitClosesExtraSocketAndReusesReleasedPermit() throws Exception {
        try (TcpServer server = server(1, 5000)) {
            server.start();
            try (Socket first = connect(server)) {
                first.getOutputStream().write('K');
                first.getOutputStream().flush();
                await(() -> server.activeConnectionCount() == 1);
                try (Socket rejected = connect(server)) {
                    assertClosed(rejected);
                }
                byte[] bytes = request();
                first.getOutputStream().write(bytes, 1, bytes.length - 1);
                first.getOutputStream().flush();
                readSuccess(first);
            }
            await(() -> server.activeConnectionCount() == 0);
            requestSuccess(server);
        }
    }

    @Test
    void closeStopsActiveReadAndReleasesListeningPort() throws Exception {
        try (TcpServer server = server(1, 5000)) {
            server.start();
            int port = server.localPort();
            try (Socket socket = connect(server)) {
                socket.getOutputStream().write('K');
                socket.getOutputStream().flush();
                await(() -> server.activeConnectionCount() == 1);
                server.close();
                server.close();
                assertClosed(socket);
                await(() -> server.activeConnectionCount() == 0);
                try (ServerSocket rebound = new ServerSocket()) {
                    rebound.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
                    assertEquals(port, rebound.getLocalPort());
                }
            }
        }
    }

    @Test
    void refusesRestartAndStartAfterClose() throws Exception {
        try (TcpServer server = server(1, 5000)) {
            server.start();
            assertThrows(IllegalStateException.class, server::start);
        }
        TcpServer closed = server(1, 5000);
        closed.close();
        assertThrows(IllegalStateException.class, closed::start);
    }

    @Test
    void repeatedlyStartsServesAndClosesWithoutLeavingListenerBehind() throws Exception {
        for (int index = 0; index < 20; index++) {
            try (TcpServer server = server(2, 5000)) {
                server.start();
                requestSuccess(server);
                int port = server.localPort();
                server.close();
                try (ServerSocket rebound = new ServerSocket()) {
                    rebound.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
                    assertEquals(port, rebound.getLocalPort());
                }
            }
        }
    }

    @Test
    void bindFailureDoesNotDisturbExistingListener() throws Exception {
        try (ServerSocket blocker = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             TcpServer server = new TcpServer(new InetSocketAddress(blocker.getInetAddress(),
                     blocker.getLocalPort()), manifests, chunks, commits, 1, 5000)) {
            assertThrows(java.io.IOException.class, server::start);
            assertFalse(blocker.isClosed());
        }
    }
}
