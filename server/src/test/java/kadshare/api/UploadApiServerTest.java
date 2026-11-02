package kadshare.api;

import kadshare.config.NodeConfig;
import kadshare.dht.*;
import kadshare.model.*;
import kadshare.protocol.udp.UdpTransport;
import kadshare.storage.*;
import kadshare.transfer.*;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class UploadApiServerTest {
    @TempDir Path root;

    @Test void uploadChunksCommitsAndPublishesRecordOverUdp() throws Exception {
        try (Fixture peer = new Fixture(root.resolve("peer")); Fixture node = new Fixture(root.resolve("node"))) {
            node.routing.observe(new Contact(peer.id, (Inet4Address) InetAddress.getLoopbackAddress(), peer.config.udpPort()));
            byte[] data = new byte[Manifest.CHUNK_SIZE + 71];
            new Random(17).nextBytes(data);
            HttpResponse<String> accepted = node.upload(data, "b%C3%A1o+c%C3%A1o.txt");
            assertEquals(202, accepted.statusCode());
            String location = accepted.headers().firstValue("Location").orElseThrow();
            String job = node.awaitJob(location);
            assertTrue(job.contains("\"state\":\"COMPLETE\""), job);
            assertTrue(job.contains("\"announceSucceeded\":1"), job);
            Path expected = root.resolve("expected"); Files.write(expected, data);
            FileId fileId = new FileId(HashUtils.sha256(expected));
            assertTrue(node.commits.isVerifiedComplete(fileId));
            Manifest manifest = node.manifests.get(fileId);
            assertEquals("báo+cáo.txt", manifest.fileName());
            assertEquals(2, manifest.chunkCount());
            assertArrayEquals(Arrays.copyOfRange(data, Manifest.CHUNK_SIZE, data.length), node.chunks.readVerified(manifest, 1));
            var records = peer.providers.find(NodeId.fromHex(fileId.hex()), 20);
            assertEquals(1, records.size());
            assertEquals(node.id, records.getFirst().nodeId());
            assertEquals(node.config.tcpPort(), records.getFirst().tcpPort());
            assertTrue(job.contains("\"replicaSucceeded\":0"));
        }
    }

    @Test void emptyAndRepeatedUploadsKeepVerifiedContent() throws Exception {
        try (Fixture node = new Fixture(root)) {
            for (int i = 0; i < 2; i++) {
                var response = node.upload(new byte[0], "empty.txt");
                assertEquals(202, response.statusCode());
                String job = node.awaitJob(response.headers().firstValue("Location").orElseThrow());
                assertTrue(job.contains("\"state\":\"COMPLETE\""), job);
                assertTrue(job.contains("\"announceState\":\"LOCAL_ONLY\""), job);
            }
            assertTrue(node.commits.isVerifiedComplete(new FileId(FileId.EMPTY_SHA256)));
        }
    }

    @Test void rejectsMalformedNamesLengthsAndUnknownRoutes() throws Exception {
        try (Fixture node = new Fixture(root)) {
            for (String name : List.of("..", "%2Fetc", "%5Cbad", "%00", "%C3%28", "%ZZ", "%0A", "")) {
                assertEquals(400, node.upload(new byte[]{1}, name).statusCode(), name);
            }
            assertEquals(404, node.get("/api/jobs/" + UUID.randomUUID()).statusCode());
            assertEquals(400, node.get("/api/jobs/no-uuid").statusCode());
            assertEquals(405, node.get("/api/uploads").statusCode());
            assertEquals(404, node.get("/api/unknown").statusCode());
            assertTrue(node.raw("POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: x\r\nConnection: close\r\n\r\n").startsWith("HTTP/1.1 411"));
            assertTrue(node.raw("POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: x\r\nContent-Length: 1073741825\r\nConnection: close\r\n\r\n").startsWith("HTTP/1.1 413"));
        }
    }

    @Test void disconnectAndTimeoutCleanStagingAndNodeRemainsUsable() throws Exception {
        try (Fixture node = new Fixture(root)) {
            String request = "POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: x\r\nContent-Length: 100\r\nConnection: close\r\n\r\none";
            try (Socket socket = new Socket("127.0.0.1", node.config.httpPort())) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                socket.shutdownOutput();
                socket.getInputStream().readAllBytes();
            }
            try (Socket socket = new Socket("127.0.0.1", node.config.httpPort())) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                assertEquals(-1, socket.getInputStream().read());
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (true) {
                try (var paths = Files.list(root.resolve("staging"))) {
                    if (paths.findAny().isEmpty()) break;
                }
                assertTrue(System.nanoTime() < deadline, "Staging leaked");
                Thread.sleep(10);
            }
            assertEquals(202, node.upload(new byte[]{1, 2}, "ok.txt").statusCode());
        }
    }

    @Test void readinessAndAdmissionLimitsRejectWithoutReadingBody() throws Exception {
        try (Fixture node = new Fixture(root)) {
            node.ready = false;
            assertEquals(503, node.upload(new byte[]{1}, "x").statusCode());
            node.ready = true;
            try (Socket socket = new Socket("127.0.0.1", node.config.httpPort())) {
                socket.getOutputStream().write(("POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: x\r\nContent-Length: 100\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                while (!Files.exists(root.resolve("staging"))) {
                    assertTrue(System.nanoTime() < deadline); Thread.sleep(5);
                }
                assertEquals(503, node.upload(new byte[]{1}, "x").statusCode());
            }
        }
    }

    @Test void decodingIsStrictAndExactlyOnce() {
        assertEquals("a+b.txt", UploadApiHandler.decodeName("a+b.txt"));
        assertEquals("%2F.txt", UploadApiHandler.decodeName("%252F.txt"));
        assertThrows(IllegalArgumentException.class, () -> UploadApiHandler.decodeName("a".repeat(256)));
    }

    @Test void uploadedFileCanBeDownloadedAndExportedThroughTheSharedServer() throws Exception {
        try (Fixture node = new Fixture(root)) {
            byte[] bytes = new byte[Manifest.CHUNK_SIZE + 73];
            new Random(24).nextBytes(bytes);
            var upload = node.upload(bytes, "merged.bin");
            assertEquals(202, upload.statusCode());
            String location = upload.headers().firstValue("Location").orElseThrow();
            String result = node.awaitJob(location);
            assertTrue(result.contains("\"state\":\"COMPLETE\""), result);
            Path source = root.resolve("expected"); Files.write(source, bytes);
            String id = HashUtils.sha256(source);
            var download = node.client.send(HttpRequest.newBuilder(node.uri("/api/downloads"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"fileId\":\"" + id + "\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, download.statusCode(), download.body());
            assertTrue(download.body().contains("\"kind\":\"DOWNLOAD\""), download.body());
            var content = node.client.send(HttpRequest.newBuilder(node.uri("/api/files/" + id + "/content"))
                    .GET().build(), HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, content.statusCode());
            assertArrayEquals(bytes, content.body());
            for (String action : List.of("cancel", "resume")) {
                var unsupported = node.client.send(HttpRequest.newBuilder(node.uri(location + "/" + action))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(409, unsupported.statusCode());
                assertTrue(unsupported.body().contains("UNSUPPORTED_JOB_ACTION"));
            }
        }
    }

    @Test void progressingUploadCanOutlastTheDownloadControlDeadline() throws Exception {
        try (Fixture node = new Fixture(root); Socket socket = new Socket("127.0.0.1", node.config.httpPort())) {
            socket.setSoTimeout(5000);
            var output = socket.getOutputStream();
            output.write(("POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: slow.bin\r\n"
                    + "Content-Length: 60\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            // Continue making progress beyond the shared server's ten-second control timeout.
            for (int index = 0; index < 60; index++) {
                output.write(index);
                output.flush();
                Thread.sleep(200);
            }
            String response = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(response.startsWith("HTTP/1.1 202"), response);
            String jobId = java.util.regex.Pattern.compile("\"jobId\":\"([^\"]+)\"")
                    .matcher(response).results().findFirst().orElseThrow().group(1);
            String job = node.awaitJob("/api/jobs/" + jobId);
            assertTrue(job.contains("\"state\":\"COMPLETE\""), job);
        }
    }

    @Test void cannotPublishUnverifiedFile() throws Exception {
        try (Fixture node = new Fixture(root)) {
            assertThrows(IllegalStateException.class, () -> node.publisher.publish(new FileId(FileId.EMPTY_SHA256)));
        }
    }

    @Test void storeRejectionIsReportedSeparatelyFromLocalSuccess() throws Exception {
        try (Fixture peer = new Fixture(root.resolve("peer")); Fixture node = new Fixture(root.resolve("node"))) {
            NodeId key = NodeId.fromHex(FileId.EMPTY_SHA256);
            for (int i = 0; i < ProviderStore.MAX_PROVIDERS_PER_KEY; i++) {
                assertTrue(peer.providers.publish(key, new ProviderEntry(NodeId.random(),
                        (Inet4Address) InetAddress.getLoopbackAddress(), 4001)));
            }
            node.routing.observe(new Contact(peer.id, (Inet4Address) InetAddress.getLoopbackAddress(), peer.config.udpPort()));
            var response = node.upload(new byte[0], "empty.txt");
            String job = node.awaitJob(response.headers().firstValue("Location").orElseThrow());
            assertTrue(job.contains("\"state\":\"COMPLETE\""), job);
            assertTrue(job.contains("\"localStored\":true"), job);
            assertTrue(job.contains("\"announceState\":\"FAILED\""), job);
            assertTrue(job.contains("STORAGE_FULL"), job);
            assertTrue(node.commits.isVerifiedComplete(new FileId(FileId.EMPTY_SHA256)));
        }
    }

    @Test void conflictingMetadataFailsJobWithoutPublishing() throws Exception {
        try (Fixture node = new Fixture(root)) {
            Path source = root.resolve("original"); Files.write(source, new byte[]{9});
            FileId id = new FileId(HashUtils.sha256(source));
            node.manifests.put(new Manifest(1, id, 1, Manifest.CHUNK_SIZE, List.of("0".repeat(64)), "old"));
            var response = node.upload(new byte[]{9}, "new");
            String job = node.awaitJob(response.headers().firstValue("Location").orElseThrow());
            assertTrue(job.contains("\"state\":\"FAILED\""), job);
            assertTrue(job.contains("\"localStored\":false"), job);
            assertTrue(job.contains("\"announceAttempted\":0"), job);
            assertFalse(node.commits.isVerifiedComplete(id));
        }
    }

    @Test void shutdownDuringReceptionCleansPrivateStaging() throws Exception {
        try (Fixture node = new Fixture(root); Socket socket = new Socket("127.0.0.1", node.config.httpPort())) {
            socket.getOutputStream().write(("POST /api/uploads HTTP/1.1\r\nHost: localhost\r\nX-File-Name: x\r\nContent-Length: 100\r\n\r\none").getBytes(StandardCharsets.US_ASCII));
            long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            while (!Files.exists(root.resolve("staging"))) {
                assertTrue(System.nanoTime() < deadline); Thread.sleep(5);
            }
            node.api.close();
            try (var paths = Files.list(root.resolve("staging"))) { assertEquals(0, paths.count()); }
        }
    }

    private static int port() throws Exception {
        try (var socket = new java.net.ServerSocket(0)) { return socket.getLocalPort(); }
    }

    @Test void servesPackagedWebAndAssetsOnTheApiPort() throws Exception {
        try (Fixture node = new Fixture(root)) {
            for (String path : List.of("/", "/index.html", "/styles.css", "/app.js")) {
                var response = node.get(path);
                assertEquals(200, response.statusCode(), path);
                String resource = path.equals("/") ? "index.html" : path.substring(1);
                try (var input = UploadApiServerTest.class.getResourceAsStream("/web/" + resource)) {
                    assertNotNull(input);
                    assertEquals(new String(input.readAllBytes(), StandardCharsets.UTF_8), response.body());
                }
                String type = path.endsWith(".css") ? "text/css" : path.endsWith(".js")
                        ? "text/javascript" : "text/html";
                assertEquals(type + "; charset=utf-8", response.headers().firstValue("Content-Type").orElseThrow());
                assertEquals("nosniff", response.headers().firstValue("X-Content-Type-Options").orElseThrow());
            }
            // The root context must not intercept existing API routes.
            assertEquals(400, node.get("/api/jobs/not-a-uuid").statusCode());
        }
    }

    @Test void webHeadHasLengthWithoutBodyAndOnlyAllowsReadMethods() throws Exception {
        try (Fixture node = new Fixture(root)) {
            var get = node.get("/");
            var head = node.client.send(HttpRequest.newBuilder(node.uri("/"))
                    .method("HEAD", HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, head.statusCode());
            assertEquals("", head.body());
            assertEquals(get.headers().firstValue("Content-Length"), head.headers().firstValue("Content-Length"));
            var post = node.client.send(HttpRequest.newBuilder(node.uri("/"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(405, post.statusCode());
            assertEquals("GET, HEAD", post.headers().firstValue("Allow").orElseThrow());
        }
    }

    @Test void webDoesNotExposeOtherResourcesOrStoragePaths() throws Exception {
        try (Fixture node = new Fixture(root)) {
            for (String path : List.of("/README.md", "/web/index.html", "/../pom.xml",
                    "/%2e%2e/pom.xml", "/%2e%2e%5cmanifest.json", "/files/manifest.json")) {
                assertEquals(404, node.get(path).statusCode(), path);
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        final NodeConfig config;
        final NodeId id = NodeId.random();
        final RoutingTable routing;
        final ProviderStore providers = new ProviderStore(Duration.ofMinutes(5));
        final UdpTransport transport;
        final RpcClient rpc;
        final ManifestStore manifests;
        final ChunkStore chunks;
        final FileCommitService commits;
        final ProviderPublisher publisher;
        final ApiServer api;
        final JobRegistry downloadJobs;
        final HttpClient client = HttpClient.newHttpClient();
        volatile boolean ready = true;
        Fixture(Path root) throws Exception {
            config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port(), port(),
                    "127.0.0.1", port(), "", 20, 300, 200, 0, 32, 3, 1000, root, 1000, 800, 1);
            routing = new RoutingTable(id, 20);
            transport = new UdpTransport(config, id, routing, providers);
            rpc = new RpcClient(config, id, transport); transport.setResponseHandler(rpc);
            manifests = new ManifestStore(root); chunks = new ChunkStore(root);
            commits = new FileCommitService(manifests, chunks, new FileStateStore(root));
            publisher = new ProviderPublisher(config, new LookupEngine(config, id, routing, rpc), rpc, commits);
            downloadJobs = new JobRegistry(new DhtDownloader(id, providers, new LookupEngine(config, id, routing, rpc),
                    new Downloader(manifests, chunks, commits, new kadshare.protocol.tcp.ChunkClient(config)), commits));
            api = new ApiServer(config, downloadJobs, commits, () -> ready,
                    new UploadService(manifests, chunks, commits), publisher);
            transport.start(); api.start();
        }
        URI uri(String path) { return URI.create("http://127.0.0.1:" + config.httpPort() + path); }
        HttpResponse<String> upload(byte[] bytes, String name) throws Exception {
            return client.send(HttpRequest.newBuilder(uri("/api/uploads")).header("X-File-Name", name)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build(), HttpResponse.BodyHandlers.ofString());
        }
        HttpResponse<String> get(String path) throws Exception {
            return client.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        }
        String awaitJob(String location) throws Exception {
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (true) {
                String body = get(location).body();
                if (body.contains("\"state\":\"COMPLETE\"") || body.contains("\"state\":\"FAILED\"")) return body;
                assertTrue(System.nanoTime() < deadline, body); Thread.sleep(10);
            }
        }
        String raw(String request) throws Exception {
            try (Socket socket = new Socket("127.0.0.1", config.httpPort())) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                return new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            }
        }
        @Override public void close() { api.close(); downloadJobs.close(); client.close(); rpc.close(); transport.close(); routing.close(); }
    }
}
