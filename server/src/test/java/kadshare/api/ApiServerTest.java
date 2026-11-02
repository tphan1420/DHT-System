package kadshare.api;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonToken;
import kadshare.config.NodeConfig;
import kadshare.dht.LookupEngine;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderStore;
import kadshare.dht.RoutingTable;
import kadshare.dht.RpcClient;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.NodeId;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.protocol.tcp.KtpFrameCodec;
import kadshare.protocol.udp.UdpTransport;
import kadshare.storage.*;
import kadshare.transfer.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class ApiServerTest {
    @TempDir Path temporary;

    private final class Node implements AutoCloseable {
        private final NodeId id = NodeId.random();
        private final ProviderStore providers = new ProviderStore(Duration.ofHours(1));
        private final RoutingTable routing = new RoutingTable(id, 20);
        private final ManifestStore manifests = new ManifestStore(temporary);
        private final ChunkStore chunks = new ChunkStore(temporary);
        private final FileCommitService commits = new FileCommitService(manifests, chunks, new FileStateStore(temporary));
        private final AtomicBoolean ready = new AtomicBoolean();
        private final UdpTransport udp;
        private final RpcClient rpc;
        private final JobRegistry jobs;
        private final ApiServer api;
        private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

        Node() throws Exception {
            this(10_000);
        }

        Node(int timeoutMillis) throws Exception {
            this(timeoutMillis, false);
        }

        Node(int timeoutMillis, boolean persistent) throws Exception {
            int port;
            try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getLoopbackAddress())) {
                port = socket.getLocalPort();
            }
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port,
                    4001, "127.0.0.1", 8080, "", 20, 86400, 100, 0, 256, 3, 500, temporary);
            udp = new UdpTransport(config, id, routing, providers);
            rpc = new RpcClient(config, id, udp);
            udp.setResponseHandler(rpc);
            var downloader = new DhtDownloader(id, providers,
                    new LookupEngine(config, id, routing, rpc),
                    new Downloader(manifests, chunks, commits, new ChunkClient()), commits);
            jobs = persistent ? new JobRegistry(downloader, new DownloadJobStore(temporary)) : new JobRegistry(downloader);
            if (persistent) {
                new FileRecovery(temporary, commits).recover();
                jobs.recover(manifests, chunks, commits);
            }
            udp.start();
            api = new ApiServer(new InetSocketAddress("127.0.0.1", 0), jobs, commits, ready::get, timeoutMillis);
            api.start();
        }

        HttpResponse<String> request(String method, String path, String body, String type) throws Exception {
            var builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.localPort() + path))
                    .timeout(Duration.ofSeconds(4));
            if (type != null) builder.header("Content-Type", type);
            return client.send(builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> download(FileId id) throws Exception {
            return request("POST", "/api/downloads", "{\"fileId\":\"" + id.hex() + "\"}", "application/json");
        }

        String awaitState(String job, String state) {
            return assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
                while (true) {
                    var response = request("GET", "/api/jobs/" + job, null, null);
                    assertEquals(200, response.statusCode());
                    if (state.equals(field(response.body(), "state"))) return response.body();
                    Thread.sleep(5);
                }
            });
        }

        Manifest completeLocal() throws Exception {
            return completeLocal(new byte[] {1, 2, 3}, "source.bin");
        }

        Manifest completeLocal(byte[] content, String name) throws Exception {
            Path source = Files.write(temporary.resolve("source.bin"), content);
            var built = ManifestBuilder.build(source, temporary.resolve("staging"));
            Manifest builtManifest = built.manifest();
            Manifest manifest = new Manifest(1, builtManifest.fileId(), builtManifest.fileSize(),
                    Manifest.CHUNK_SIZE, builtManifest.chunkHashes(), name);
            manifests.put(manifest);
            for (int index = 0; index < manifest.chunkCount(); index++) {
                try (var input = Files.newInputStream(built.chunks().get(index))) {
                    chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
                }
            }
            commits.commit(manifest.fileId());
            return manifest;
        }

        public void close() {
            api.close();
            jobs.close();
            routing.close();
            rpc.close();
            udp.close();
            client.close();
        }
    }

    private String field(String json, String name) throws Exception {
        try (var parser = new JsonFactory().createParser(json)) {
            while (parser.nextToken() != null) {
                if (parser.currentToken() == JsonToken.FIELD_NAME && parser.currentName().equals(name)) {
                    parser.nextToken();
                    return parser.getValueAsString();
                }
            }
        }
        return null;
    }

    private Socket beginContent(Node node, Manifest manifest) throws Exception {
        Socket socket = new Socket();
        socket.setReceiveBufferSize(65_536);
        socket.connect(new InetSocketAddress("127.0.0.1", node.api.localPort()), 2000);
        socket.setSoTimeout(5000);
        String request = "GET /api/files/" + manifest.fileId().hex()
                + "/content HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        socket.getOutputStream().write(request.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        socket.getOutputStream().flush();
        var headers = new java.io.ByteArrayOutputStream();
        while (headers.size() < 8192) {
            int value = socket.getInputStream().read();
            assertNotEquals(-1, value);
            headers.write(value);
            String text = headers.toString(java.nio.charset.StandardCharsets.US_ASCII);
            if (text.endsWith("\r\n\r\n")) {
                assertTrue(text.startsWith("HTTP/1.1 200"));
                return socket;
            }
        }
        socket.close();
        throw new AssertionError("Response headers were too large");
    }

    private void awaitNoReaders(Node node, FileId id) {
        assertTimeoutPreemptively(Duration.ofSeconds(4), () -> {
            while (node.commits.hasActiveReaders(id)) Thread.sleep(5);
        });
    }

    @Test
    void clientDisconnectReleasesLeaseKeepsFileAndAllowsAnotherExport() throws Exception {
        try (Node node = new Node()) {
            byte[] bytes = new byte[8 * 1024 * 1024];
            new java.util.Random(20).nextBytes(bytes);
            Manifest manifest = node.completeLocal(bytes, "large.bin");
            try (Socket client = beginContent(node, manifest)) {
                assertTrue(node.commits.hasActiveReaders(manifest.fileId()));
                client.setSoLinger(true, 0);
            }
            awaitNoReaders(node, manifest.fileId());
            assertTrue(node.commits.isVerifiedComplete(manifest.fileId()));
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + node.api.localPort()
                    + "/api/files/" + manifest.fileId().hex() + "/content"))
                    .timeout(Duration.ofSeconds(5)).GET().build();
            var response = node.client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, response.statusCode());
            assertArrayEquals(bytes, response.body());
            awaitNoReaders(node, manifest.fileId());
        }
    }

    @Test
    void corruptionAfterHeadersClosesTruncatedBodyWithoutAppendingJson() throws Exception {
        try (Node node = new Node()) {
            byte[] bytes = new byte[8 * 1024 * 1024];
            new java.util.Random(21).nextBytes(bytes);
            Manifest manifest = node.completeLocal(bytes, "changing.bin");
            try (Socket client = beginContent(node, manifest)) {
                assertTrue(node.commits.hasActiveReaders(manifest.fileId()));
                String last = String.format(java.util.Locale.ROOT, "%08d.chunk", manifest.chunkCount() - 1);
                Path chunk = temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks").resolve(last);
                Files.write(chunk, new byte[Manifest.CHUNK_SIZE]);
                byte[] received = client.getInputStream().readAllBytes();
                assertTrue(received.length < bytes.length);
                assertArrayEquals(java.util.Arrays.copyOf(bytes, received.length), received);
            }
            awaitNoReaders(node, manifest.fileId());
            assertFalse(node.commits.isVerifiedComplete(manifest.fileId()));
            assertEquals(409, node.request("GET", "/api/files/" + manifest.fileId().hex() + "/content", null, null).statusCode());
        }
    }

    @Test
    void exportsVerifiedContentOfflineWithSafeUnicodeNameAndExactLength() throws Exception {
        try (Node node = new Node()) {
            byte[] bytes = new byte[600_000];
            new java.util.Random(19).nextBytes(bytes);
            Manifest manifest = node.completeLocal(bytes, "báo cáo: \"v1\"?.pdf");
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + node.api.localPort()
                    + "/api/files/" + manifest.fileId().hex() + "/content")).GET().build();
            var response = node.client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, response.statusCode());
            assertArrayEquals(bytes, response.body());
            assertEquals("600000", response.headers().firstValue("Content-Length").orElseThrow());
            assertEquals("application/octet-stream", response.headers().firstValue("Content-Type").orElseThrow());
            String disposition = response.headers().firstValue("Content-Disposition").orElseThrow();
            String encoded = disposition.substring(disposition.indexOf("UTF-8''") + 7);
            assertEquals("báo cáo_ _v1__.pdf", URLDecoder.decode(encoded, java.nio.charset.StandardCharsets.UTF_8));
            assertFalse(node.commits.hasActiveReaders(manifest.fileId()));
            assertTrue(node.commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 262144})
    void exportsEmptySingleByteAndExactChunkBoundary(int size) throws Exception {
        try (Node node = new Node()) {
            byte[] bytes = new byte[size];
            new java.util.Random(2).nextBytes(bytes);
            Manifest manifest = node.completeLocal(bytes, "data.bin");
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + node.api.localPort()
                    + "/api/files/" + manifest.fileId().hex() + "/content")).GET().build();
            var response = node.client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, response.statusCode());
            assertArrayEquals(bytes, response.body());
            assertEquals(Integer.toString(size), response.headers().firstValue("Content-Length").orElseThrow());
            assertFalse(node.commits.hasActiveReaders(manifest.fileId()));
        }
    }

    @Test
    void contentRejectsMissingIncompleteCorruptFilesAndBadRequests() throws Exception {
        try (Node node = new Node()) {
            String missing = "/api/files/" + "a".repeat(64) + "/content";
            assertEquals(404, node.request("GET", missing, null, null).statusCode());
            assertEquals(400, node.request("GET", "/api/files/abc/content", null, null).statusCode());
            var wrongMethod = node.request("POST", missing, null, null);
            assertEquals(405, wrongMethod.statusCode());
            assertEquals("GET", wrongMethod.headers().firstValue("Allow").orElseThrow());
            assertEquals(400, node.request("GET", missing, "x", null).statusCode());
            Manifest empty = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0,
                    Manifest.CHUNK_SIZE, List.of(), "empty.bin");
            node.manifests.put(empty);
            assertEquals(409, node.request("GET", "/api/files/" + empty.fileId().hex() + "/content", null, null).statusCode());
            Manifest manifest = node.completeLocal();
            Path chunk = temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks/00000000.chunk");
            Files.write(chunk, new byte[] {9, 9, 9});
            var invalid = node.request("GET", "/api/files/" + manifest.fileId().hex() + "/content", null, null);
            assertEquals(409, invalid.statusCode());
            assertEquals("LOCAL_DATA_INVALID", field(invalid.body(), "error"));
            assertFalse(node.commits.isVerifiedComplete(manifest.fileId()));
            assertFalse(node.commits.hasActiveReaders(manifest.fileId()));
        }
    }

    @Test
    void sameJobUrlSurvivesRestartAndResumeNeedsExplicitPost() throws Exception {
        String oldId;
        try (Node first = new Node(10_000, true)) {
            first.ready.set(true);
            var response = first.download(new FileId("a".repeat(64)));
            assertEquals(202, response.statusCode());
            oldId = field(response.body(), "jobId");
            first.awaitState(oldId, "FAILED");
        }
        try (Node reopened = new Node(10_000, true)) {
            var restored = reopened.request("GET", "/api/jobs/" + oldId, null, null);
            assertEquals(200, restored.statusCode());
            assertEquals(oldId, field(restored.body(), "jobId"));
            assertEquals("WAITING_USER", field(restored.body(), "state"));
            assertEquals("0", field(restored.body(), "verifiedBytes"));
            assertEquals(503, reopened.request("POST", "/api/jobs/" + oldId + "/resume", null, null).statusCode());
            reopened.ready.set(true);
            var resumed = reopened.request("POST", "/api/jobs/" + oldId + "/resume", null, null);
            assertEquals(202, resumed.statusCode());
            String next = field(resumed.body(), "jobId");
            assertNotEquals(oldId, next);
            reopened.awaitState(next, "FAILED");
            assertEquals("WAITING_USER", field(reopened.request("GET", "/api/jobs/" + oldId, null, null).body(), "state"));
        }
    }

    @Test
    void servesPackagedUiAssetsAndHeadWithoutExposingOtherResources() throws Exception {
        try (Node node = new Node()) {
            var index = node.request("GET", "/", null, null);
            assertEquals(200, index.statusCode());
            assertTrue(index.headers().firstValue("Content-Type").orElseThrow().startsWith("text/html"));
            assertTrue(index.body().contains("id=\"download-form\""));
            assertTrue(index.headers().firstValue("Content-Security-Policy").orElseThrow().contains("connect-src 'self'"));
            var script = node.request("GET", "/app.js", null, null);
            assertEquals(200, script.statusCode());
            assertTrue(script.headers().firstValue("Content-Type").orElseThrow().startsWith("text/javascript"));
            var head = node.request("HEAD", "/app.js", null, null);
            assertEquals(200, head.statusCode());
            assertEquals("", head.body());
            assertEquals(script.headers().firstValue("Content-Length"), head.headers().firstValue("Content-Length"));
            assertEquals(200, node.request("GET", "/styles.css", null, null).statusCode());
            assertEquals(404, node.request("GET", "/web/README.md", null, null).statusCode());
            assertEquals(404, node.request("GET", "/%2e%2e/pom.xml", null, null).statusCode());
            var wrongMethod = node.request("POST", "/", null, null);
            assertEquals(405, wrongMethod.statusCode());
            assertEquals("GET, HEAD", wrongMethod.headers().firstValue("Allow").orElseThrow());
        }
    }

    @Test
    void offlineDownloadRecognizesCompleteBytesEvenWithoutPreviousReadyFlag() throws Exception {
        try (Node node = new Node()) {
            Manifest manifest = node.completeLocal();
            node.commits.invalidate(manifest.fileId());
            assertFalse(node.commits.isVerifiedComplete(manifest.fileId()));
            var result = node.download(manifest.fileId());
            assertEquals(200, result.statusCode());
            assertEquals("COMPLETE", field(result.body(), "state"));
            assertTrue(node.commits.isVerifiedComplete(manifest.fileId()));
        }
    }

    @Test
    void timesOutIncompleteMetadataAndContinuesServingOtherClients() throws Exception {
        try (Node node = new Node(300); Socket stalled = new Socket("127.0.0.1", node.api.localPort())) {
            stalled.setSoTimeout(2000);
            String headers = "POST /api/downloads HTTP/1.1\r\nHost: localhost\r\n"
                    + "Content-Type: application/json\r\nContent-Length: 100\r\n\r\n{";
            stalled.getOutputStream().write(headers.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            stalled.getOutputStream().flush();
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                try {
                    while (stalled.getInputStream().read() != -1) { }
                } catch (java.net.SocketException exception) {
                }
            });
            assertEquals(503, node.download(new FileId("a".repeat(64))).statusCode());
        }
    }

    @Test
    void rejectsMalformedRequestsAndRemainsAvailable() throws Exception {
        try (Node node = new Node()) {
            for (String body : List.of("{}", "[]", "{\"fileId\":1}", "{\"fileId\":\"abc\"}", "broken")) {
                assertEquals(400, node.request("POST", "/api/downloads", body, "application/json").statusCode());
            }
            assertEquals(415, node.request("POST", "/api/downloads", "{}", "text/plain").statusCode());
            assertEquals(413, node.request("POST", "/api/downloads", " ".repeat(16_385), "application/json").statusCode());
            var wrongMethod = node.request("GET", "/api/downloads", null, null);
            assertEquals(405, wrongMethod.statusCode());
            assertEquals("POST", wrongMethod.headers().firstValue("Allow").orElseThrow());
            assertEquals(404, node.request("GET", "/api/unknown", null, null).statusCode());
            assertEquals(400, node.request("GET", "/api/jobs/not-a-uuid", null, null).statusCode());
            assertEquals(404, node.request("GET", "/api/jobs/" + UUID.randomUUID(), null, null).statusCode());
            var unavailable = node.download(new FileId("a".repeat(64)));
            assertEquals(503, unavailable.statusCode());
            assertEquals("DHT_UNAVAILABLE", field(unavailable.body(), "error"));
        }
    }

    @Test
    void acceptsBackgroundJobAndExposesFailureThenResumesWithNewId() throws Exception {
        try (Node node = new Node()) {
            node.ready.set(true);
            var response = node.download(new FileId("a".repeat(64)));
            assertEquals(202, response.statusCode());
            String id = field(response.body(), "jobId");
            assertNotNull(id);
            String failed = node.awaitState(id, "FAILED");
            assertEquals("NO_PROVIDER", field(failed, "code"));
            assertNull(field(failed, "fileSize"));
            assertEquals("0", field(failed, "verifiedBytes"));
            var resumed = node.request("POST", "/api/jobs/" + id + "/resume", null, null);
            assertEquals(202, resumed.statusCode());
            assertNotEquals(id, field(resumed.body(), "jobId"));
            assertEquals(200, node.request("POST", "/api/jobs/" + id + "/cancel", null, null).statusCode());
            assertEquals(400, node.request("POST", "/api/jobs/" + id + "/cancel", "x", null).statusCode());
            assertEquals(405, node.request("GET", "/api/jobs/" + id + "/resume", null, null).statusCode());
        }
    }

    @Test
    void servesVerifiedLocalResultWhileOfflineAndDoesNotTrustOldCompleteJob() throws Exception {
        try (Node node = new Node()) {
            Manifest manifest = node.completeLocal();
            var complete = node.download(manifest.fileId());
            assertEquals(200, complete.statusCode());
            assertEquals("COMPLETE", field(complete.body(), "state"));
            assertEquals("3", field(complete.body(), "verifiedBytes"));
            String oldJob = field(complete.body(), "jobId");
            assertEquals(409, node.request("POST", "/api/jobs/" + oldJob + "/resume", null, null).statusCode());
            Files.delete(temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks/00000000.chunk"));
            assertEquals(503, node.download(manifest.fileId()).statusCode());
            node.ready.set(true);
            var fresh = node.download(manifest.fileId());
            assertEquals(202, fresh.statusCode());
            assertNotEquals(oldJob, field(fresh.body(), "jobId"));
            node.awaitState(field(fresh.body(), "jobId"), "FAILED");
        }
    }

    @Test
    void corruptLocalDataReturnsConflictRatherThanOldCompleteSuccess() throws Exception {
        try (Node node = new Node()) {
            Manifest manifest = node.completeLocal();
            assertEquals(200, node.download(manifest.fileId()).statusCode());
            Files.write(temporary.resolve("files").resolve(manifest.fileId().hex()).resolve("chunks/00000000.chunk"),
                    new byte[] {9, 9, 9});
            var failed = node.download(manifest.fileId());
            assertEquals(409, failed.statusCode());
            assertEquals("LOCAL_DATA_INVALID", field(failed.body(), "error"));
        }
    }

    @Test
    void httpCancelStopsBlockedTcpJobAndResumeGetsAnotherGeneration() throws Exception {
        try (Node node = new Node(); ServerSocket peer = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch disconnected = new CountDownLatch(1);
            Thread receiver = Thread.ofVirtual().start(() -> {
                try (var socket = peer.accept()) {
                    var header = KtpFrameCodec.readHeader(socket.getInputStream());
                    new DataInputStream(socket.getInputStream()).readNBytes(header.payloadLength());
                    entered.countDown();
                    while (socket.getInputStream().read() != -1) { }
                    disconnected.countDown();
                } catch (Exception exception) {
                    disconnected.countDown();
                }
            });
            FileId file = new FileId("a".repeat(64));
            node.providers.publish(new NodeId(file.toBytes()), new ProviderEntry(NodeId.random(),
                    (Inet4Address) InetAddress.getByName("127.0.0.1"), peer.getLocalPort()));
            node.ready.set(true);
            String job = field(node.download(file).body(), "jobId");
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertEquals(202, node.request("POST", "/api/jobs/" + job + "/cancel", null, null).statusCode());
            node.awaitState(job, "CANCELLED");
            assertTrue(disconnected.await(2, TimeUnit.SECONDS));
            assertEquals(200, node.request("POST", "/api/jobs/" + job + "/cancel", null, null).statusCode());
            node.ready.set(false);
            assertEquals(503, node.request("POST", "/api/jobs/" + job + "/resume", null, null).statusCode());
            node.ready.set(true);
            var resumed = node.request("POST", "/api/jobs/" + job + "/resume", null, null);
            assertEquals(202, resumed.statusCode());
            String newJob = field(resumed.body(), "jobId");
            assertNotEquals(job, newJob);
            node.request("POST", "/api/jobs/" + newJob + "/cancel", null, null);
            node.awaitState(newJob, "CANCELLED");
            receiver.join(1000);
        }
    }
}
