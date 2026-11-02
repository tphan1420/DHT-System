package kadshare.api;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.StorageFullException;
import kadshare.transfer.ProviderPublisher;
import kadshare.transfer.UploadService;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** HTTP owns staging and job lifetime. No application lock is held across disk/network I/O. */
public final class ApiServer implements AutoCloseable {
    static {
        // JDK HttpServer otherwise drains an unread rejected body on close, which can block forever.
        // This node owns its HTTP server; discard the connection instead of draining untrusted input.
        System.setProperty("sun.net.httpserver.drainAmount", "0");
        System.setProperty("sun.net.httpserver.maxReqTime", "600");
        System.setProperty("sun.net.httpserver.maxRspTime", "30");
    }
    private static final JsonFactory JSON = new JsonFactory();
    private final NodeConfig config;
    private final UploadService uploads;
    private final ProviderPublisher publisher;
    private final BooleanSupplier ready;
    private final HttpServer server;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("http-upload-watchdog").factory());
    private final Map<UUID, Job> jobs = new HashMap<>();
    private final Map<HttpExchange, Reception> receptions = new ConcurrentHashMap<>();
    private final Map<Path, Job> ownedDirectories = new ConcurrentHashMap<>();
    private int active;
    private boolean closed;

    public ApiServer(NodeConfig config, UploadService uploads, ProviderPublisher publisher,
                     BooleanSupplier ready) throws IOException {
        this.config = config;
        this.uploads = uploads;
        this.publisher = publisher;
        this.ready = ready;
        server = HttpServer.create(new InetSocketAddress(config.httpBindAddress(), config.httpPort()), 0);
        server.setExecutor(workers);
        server.createContext("/api/", this::handle);
        server.createContext("/", this::serveWeb);
    }

    private void serveWeb(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            if (!method.equals("GET") && !method.equals("HEAD")) {
                exchange.getResponseHeaders().set("Allow", "GET, HEAD");
                sendError(exchange, 405, "METHOD_NOT_ALLOWED");
                return;
            }
            // A fixed allowlist prevents URL paths from exposing storage or other classpath files.
            String path = exchange.getRequestURI().getPath();
            String asset;
            String contentType;
            switch (path) {
                case "/", "/index.html" -> {
                    asset = "index.html";
                    contentType = "text/html; charset=utf-8";
                }
                case "/styles.css" -> {
                    asset = "styles.css";
                    contentType = "text/css; charset=utf-8";
                }
                case "/app.js" -> {
                    asset = "app.js";
                    contentType = "text/javascript; charset=utf-8";
                }
                default -> {
                    sendError(exchange, 404, "NOT_FOUND");
                    return;
                }
            }
            try (InputStream input = ApiServer.class.getResourceAsStream("/web/" + asset)) {
                if (input == null) {
                    sendError(exchange, 500, "WEB_ASSET_UNAVAILABLE");
                    return;
                }
                byte[] bytes = input.readAllBytes();
                var headers = exchange.getResponseHeaders();
                headers.set("Content-Type", contentType);
                headers.set("Content-Length", Integer.toString(bytes.length));
                headers.set("Cache-Control", "no-store");
                headers.set("X-Content-Type-Options", "nosniff");
                headers.set("Content-Security-Policy", "default-src 'self'; style-src 'self'; "
                        + "script-src 'self'; object-src 'none'; base-uri 'none'");
                if (method.equals("HEAD")) {
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            }
        }
    }

    public void start() {
        server.start();
        watchdog.scheduleAtFixedRate(this::expireReceptions, 100, 100, TimeUnit.MILLISECONDS);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
          try {
            String path = exchange.getRequestURI().getPath();
            if (path.equals("/api/uploads")) {
                if (!exchange.getRequestMethod().equals("POST")) throw new ApiError(405, "METHOD_NOT_ALLOWED");
                receive(exchange);
            } else if (path.startsWith("/api/jobs/")) {
                if (!exchange.getRequestMethod().equals("GET")) throw new ApiError(405, "METHOD_NOT_ALLOWED");
                UUID id;
                try {
                    String value = path.substring("/api/jobs/".length());
                    id = UUID.fromString(value);
                    if (!id.toString().equals(value)) throw new IllegalArgumentException();
                } catch (IllegalArgumentException failure) {
                    throw new ApiError(400, "INVALID_JOB_ID");
                }
                Job job;
                synchronized (this) { job = jobs.get(id); }
                if (job == null) throw new ApiError(404, "JOB_NOT_FOUND");
                send(exchange, 200, job.json());
            } else {
                throw new ApiError(404, "NOT_FOUND");
            }
          } catch (ApiError failure) {
              sendError(exchange, failure.status, failure.getMessage());
          }
        }
    }

    private void receive(HttpExchange exchange) throws IOException {
        Path directory = null;
        Job job = null;
        boolean submitted = false;
        try {
            if (!ready.getAsBoolean()) throw new ApiError(503, "DHT_NOT_READY");
            var lengths = exchange.getRequestHeaders().get("Content-Length");
            if (lengths == null) throw new ApiError(411, "LENGTH_REQUIRED");
            if (lengths.size() != 1 || !lengths.getFirst().matches("[0-9]+")
                    || exchange.getRequestHeaders().containsKey("Transfer-Encoding")) {
                throw new ApiError(400, "INVALID_LENGTH");
            }
            long size;
            try { size = Long.parseLong(lengths.getFirst()); }
            catch (NumberFormatException failure) { throw new ApiError(413, "TOO_LARGE"); }
            if (size > Manifest.MAX_FILE_SIZE) throw new ApiError(413, "TOO_LARGE");
            String name = decodeName(exchange.getRequestHeaders().getFirst("X-File-Name"));
            job = reserve(size);
            Path staging = config.dataDirectory().resolve("staging");
            Files.createDirectories(staging);
            directory = Files.createTempDirectory(staging, "upload-");
            Path source = directory.resolve("source");
            Reception reception = new Reception();
            receptions.put(exchange, reception);
            try (OutputStream output = Files.newOutputStream(source)) {
                byte[] buffer = new byte[8192];
                long remaining = size;
                while (remaining > 0) {
                    int count;
                    try {
                        count = exchange.getRequestBody().read(buffer, 0, (int) Math.min(buffer.length, remaining));
                    } catch (IOException failure) {
                        EOFException incomplete = new EOFException("Incomplete upload");
                        incomplete.initCause(failure);
                        throw incomplete;
                    }
                    if (count < 0) throw new EOFException("Incomplete upload");
                    reception.progress = System.nanoTime();
                    output.write(buffer, 0, count);
                    remaining -= count;
                }
            } finally {
                receptions.remove(exchange);
            }
            Path ownedDirectory = directory;
            Job ownedJob = job;
            byte[] accepted = job.json();
            synchronized (this) {
                if (closed) throw new ApiError(503, "STOPPING");
                ownedDirectories.put(ownedDirectory, ownedJob);
                workers.submit(() -> process(ownedJob, ownedDirectory, name));
                submitted = true;
            }
            exchange.getResponseHeaders().set("Location", "/api/jobs/" + job.id);
            send(exchange, 202, accepted);
        } catch (ApiError failure) {
            sendError(exchange, failure.status, failure.getMessage());
        } catch (IOException failure) {
            sendError(exchange, failure instanceof EOFException ? 400
                    : StorageFullException.isStorageFull(failure) ? 507 : 500,
                    failure instanceof EOFException ? "INCOMPLETE_UPLOAD" : "IO_ERROR");
        } catch (IllegalArgumentException failure) {
            sendError(exchange, 400, "INVALID_FILE_NAME");
        } finally {
            if (!submitted && job != null) {
                if (directory != null) ownedDirectories.remove(directory);
                try { if (directory != null) deleteTree(directory); }
                finally { synchronized (this) { jobs.remove(job.id); active--; } }
            }
        }
    }

    private synchronized Job reserve(long size) {
        if (closed || active >= config.maxInboundTransfers() || jobs.size() >= 1024) {
            throw new ApiError(503, "UPLOAD_CAPACITY");
        }
        Job job = new Job(size);
        jobs.put(job.id, job);
        active++;
        return job;
    }

    private void process(Job job, Path directory, String name) {
        try {
            synchronized (job) { job.state = "PROCESSING"; }
            Manifest manifest = uploads.store(directory.resolve("source"), name, directory.resolve("chunks"));
            synchronized (job) { job.manifest = manifest; }
            ProviderPublisher.Result result = publisher.publish(manifest.fileId());
            synchronized (job) { job.announce = result; job.state = "COMPLETE"; }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            job.fail("CANCELLED");
        } catch (IOException | RuntimeException failure) {
            job.fail(failure instanceof IOException io && StorageFullException.isStorageFull(io)
                    ? "STORAGE_FULL" : "IO_ERROR");
        } finally {
            try { deleteTree(directory); }
            catch (IOException failure) { job.fail("STAGING_CLEANUP_FAILED"); }
            finally {
                ownedDirectories.remove(directory);
                synchronized (this) { active--; }
            }
        }
    }

    static String decodeName(String encoded) {
        if (encoded == null || encoded.length() > 255 * 3) throw new IllegalArgumentException("Missing/large name");
        String name = URLDecoder.decode(encoded.replace("+", "%2B"), StandardCharsets.UTF_8);
        // URLDecoder replaces invalid UTF-8; validate the percent-decoded octets strictly first.
        ByteArrayOutputStream octets = new ByteArrayOutputStream();
        for (int i = 0; i < encoded.length(); i++) {
            char c = encoded.charAt(i);
            if (c == '%') {
                if (i + 2 >= encoded.length()) throw new IllegalArgumentException("Invalid escape");
                octets.write(Integer.parseInt(encoded.substring(i + 1, i + 3), 16));
                i += 2;
            } else {
                if (c > 127) throw new IllegalArgumentException("Name must be percent encoded");
                octets.write(c);
            }
        }
        try {
            StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(octets.toByteArray()));
        } catch (CharacterCodingException failure) { throw new IllegalArgumentException("Invalid UTF-8", failure); }
        new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0, Manifest.CHUNK_SIZE, java.util.List.of(), name);
        return name;
    }

    private void expireReceptions() {
        long now = System.nanoTime();
        receptions.forEach((exchange, reception) -> {
            if (now - reception.progress > TimeUnit.MILLISECONDS.toNanos(config.tcpReadTimeoutMs())
                    || now - reception.started > TimeUnit.MINUTES.toNanos(10)) exchange.close();
        });
    }

    private static void deleteTree(Path directory) throws IOException {
        try (var paths = Files.walk(directory)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        }
    }

    private static void send(HttpExchange exchange, int status, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static void sendError(HttpExchange exchange, int status, String code) throws IOException {
        exchange.getResponseHeaders().set("Connection", "close");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JsonGenerator json = JSON.createGenerator(bytes)) {
            json.writeStartObject();
            json.writeNumberField("status", status);
            json.writeStringField("error", code);
            json.writeStringField("message", code);
            json.writeEndObject();
        }
        send(exchange, status, bytes.toByteArray());
    }

    @Override public void close() {
        synchronized (this) { if (closed) return; closed = true; }
        server.stop(0);
        receptions.keySet().forEach(HttpExchange::close);
        watchdog.shutdownNow();
        workers.shutdownNow();
        workers.close();
        // A submitted task can be cancelled before its virtual thread starts its finally block.
        ownedDirectories.forEach((directory, job) -> {
            try { deleteTree(directory); job.fail("CANCELLED"); }
            catch (IOException failure) { job.fail("STAGING_CLEANUP_FAILED"); }
        });
        ownedDirectories.clear();
    }

    private static final class Reception {
        final long started = System.nanoTime();
        volatile long progress = started;
    }

    private static final class ApiError extends RuntimeException {
        final int status;
        ApiError(int status, String code) { super(code); this.status = status; }
    }

    private static final class Job {
        final UUID id = UUID.randomUUID();
        final long size;
        String state = "QUEUED";
        String error;
        Manifest manifest;
        ProviderPublisher.Result announce = new ProviderPublisher.Result("NOT_STARTED", 0, 0, null);
        Job(long size) { this.size = size; }
        synchronized void fail(String code) { state = "FAILED"; error = code; }
        synchronized byte[] json() throws IOException {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (JsonGenerator json = JSON.createGenerator(bytes)) {
                json.writeStartObject();
                json.writeStringField("jobId", id.toString());
                json.writeStringField("kind", "UPLOAD");
                json.writeStringField("state", state);
                json.writeStringField("fileId", manifest == null ? null : manifest.fileId().hex());
                json.writeNumberField("fileSize", size);
                json.writeBooleanField("localStored", manifest != null);
                json.writeNumberField("verifiedBytes", manifest == null ? 0 : size);
                json.writeNumberField("chunksDone", manifest == null ? 0 : manifest.chunkCount());
                json.writeNumberField("chunksTotal", (size + Manifest.CHUNK_SIZE - 1) / Manifest.CHUNK_SIZE);
                json.writeStringField("announceState", announce.state());
                json.writeNumberField("announceAttempted", announce.attempted());
                json.writeNumberField("announceSucceeded", announce.succeeded());
                json.writeStringField("announceError", announce.error());
                json.writeNumberField("replicaTarget", 3);
                json.writeNumberField("replicaSucceeded", 0);
                json.writeArrayFieldStart("replicaNodeIds"); json.writeEndArray();
                json.writeStringField("replicationState", "NOT_STARTED");
                json.writeFieldName("error");
                if (error == null) json.writeNull();
                else {
                    json.writeStartObject(); json.writeStringField("code", error);
                    json.writeStringField("message", error); json.writeEndObject();
                }
                json.writeEndObject();
            }
            return bytes.toByteArray();
        }
    }
}
