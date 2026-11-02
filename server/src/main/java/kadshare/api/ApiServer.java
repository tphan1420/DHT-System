package kadshare.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.FileCommitService;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileVerifier;
import kadshare.storage.StorageFullException;
import java.util.Map;
import java.nio.charset.StandardCharsets;
import kadshare.transfer.JobRegistry;
import kadshare.transfer.UploadService;
import kadshare.transfer.ProviderPublisher;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.NoSuchFileException;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

public final class ApiServer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(ApiServer.class.getName());
    static {
        // Do not drain a rejected upload body: an untrusted sender may never finish it.
        System.setProperty("sun.net.httpserver.drainAmount", "0");
        System.setProperty("sun.net.httpserver.maxReqTime", "600");
    }
    private final InetSocketAddress address;
    private final JobRegistry jobs;
    private final FileCommitService commits;
    private final BooleanSupplier networkReady;
    private final ExecutorService handlers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService deadlines = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon(true).name("kadshare-http-deadline").factory());
    private final int timeoutMillis;
    private HttpServer server;
    private boolean closed;
    private UploadApiHandler uploads;

    public ApiServer(NodeConfig config, JobRegistry jobs, FileCommitService commits,
                     BooleanSupplier networkReady) {
        this(new InetSocketAddress(config.httpBindAddress(), config.httpPort()), jobs, commits, networkReady);
    }

    public ApiServer(NodeConfig config, JobRegistry jobs, FileCommitService commits,
                     BooleanSupplier networkReady, UploadService uploadService,
                     ProviderPublisher publisher) {
        this(config, jobs, commits, networkReady);
        uploads = new UploadApiHandler(config, uploadService, publisher, networkReady);
    }

    ApiServer(InetSocketAddress address, JobRegistry jobs, FileCommitService commits,
              BooleanSupplier networkReady) {
        this(address, jobs, commits, networkReady, 10_000);
    }

    ApiServer(InetSocketAddress address, JobRegistry jobs, FileCommitService commits,
              BooleanSupplier networkReady, int timeoutMillis) {
        if (timeoutMillis < 1) throw new IllegalArgumentException("Timeout must be positive");
        this.timeoutMillis = timeoutMillis;
        this.address = Objects.requireNonNull(address, "address");
        this.jobs = Objects.requireNonNull(jobs, "jobs");
        this.commits = Objects.requireNonNull(commits, "commits");
        this.networkReady = Objects.requireNonNull(networkReady, "networkReady");
    }

    public synchronized void start() throws IOException {
        if (closed || server != null) {
            throw new IllegalStateException("HTTP server cannot start again");
        }
        server = HttpServer.create(address, 0);
        server.createContext("/", this::handle);
        server.setExecutor(handlers);
        server.start();
    }

    public synchronized int localPort() {
        if (server == null) throw new IllegalStateException("HTTP server has not started");
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        // Upload owns a streaming-body deadline, independent of short control requests.
        if (uploads != null && exchange.getRequestURI().getRawPath().equals("/api/uploads")) {
            uploads.handleUpload(exchange);
            return;
        }
        Thread handler = Thread.currentThread();
        var deadline = deadlines.schedule(handler::interrupt, timeoutMillis, TimeUnit.MILLISECONDS);
        try {
            handleRequest(exchange, () -> deadline.cancel(false));
        } finally {
            deadline.cancel(false);
            exchange.close();
        }
    }

    private void handleRequest(HttpExchange exchange, Runnable beginStreaming) throws IOException {
        Response response;
        try {
            response = route(exchange);
        } catch (RequestError error) {
            response = error(error.status, error.code, error.getMessage());
        } catch (java.io.UncheckedIOException exception) {
            response = exception.getCause() instanceof StorageFullException
                    ? error(507, "STORAGE_FULL", "Local storage is full")
                    : error(500, "IO_ERROR", "Could not persist download job");
        } catch (NoSuchElementException exception) {
            response = error(404, "NOT_FOUND", "Job not found");
        } catch (NoSuchFileException exception) {
            response = error(404, "NOT_FOUND", "Local file data not found");
        } catch (FileCommitService.FileNotReadyException exception) {
            response = error(409, "FILE_NOT_READY", "Local file is not verified complete");
        } catch (ChunkStore.CorruptChunkException | FileVerifier.FileHashMismatchException exception) {
            response = error(409, "LOCAL_DATA_INVALID", "Local file failed integrity checks");
        } catch (IllegalArgumentException exception) {
            response = error(400, "BAD_REQUEST", "Invalid request");
        } catch (IllegalStateException exception) {
            response = error(409, "INVALID_TRANSFER_STATE", "Job cannot perform this action");
        } catch (FileCommitService.CommitInProgressException exception) {
            response = error(409, "FILE_BUSY", "File verification is already in progress");
        } catch (StorageFullException exception) {
            response = error(507, "STORAGE_FULL", "Local storage is full");
        } catch (IOException exception) {
            response = error(500, "IO_ERROR", "Could not access local data");
        } catch (RuntimeException exception) {
            response = error(500, "INTERNAL_ERROR", "Request could not be completed");
        }
        try (exchange; var content = response.content()) {
            if (content != null) {
                String fileId = content.manifest().fileId().hex();
                LOG.log(System.Logger.Level.INFO, "EXPORT file=" + fileId + " event=STARTED");
                try {
                    beginStreaming.run();
                    sendContent(exchange, content);
                    LOG.log(System.Logger.Level.INFO, "EXPORT file=" + fileId + " event=SENT bytes="
                            + content.manifest().fileSize());
                } catch (IOException | RuntimeException failure) {
                    LOG.log(System.Logger.Level.WARNING, "EXPORT file=" + fileId + " event=FAILED cause="
                            + failure.getClass().getSimpleName());
                    throw failure;
                }
                return;
            }
            exchange.getResponseHeaders().set("Content-Type", response.contentType());
            exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            if (!response.contentType().startsWith("application/json")) {
                exchange.getResponseHeaders().set("Content-Security-Policy",
                        "default-src 'self'; connect-src 'self'; style-src 'self'; script-src 'self'; "
                                + "object-src 'none'; base-uri 'none'; frame-ancestors 'none'");
            }
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.getResponseHeaders().set("Connection", "close");
            boolean head = exchange.getRequestMethod().equals("HEAD");
            exchange.getResponseHeaders().set("Content-Length", Integer.toString(response.bytes().length));
            exchange.sendResponseHeaders(response.status(), head ? -1 : response.bytes().length);
            if (!head) exchange.getResponseBody().write(response.bytes());
        }
    }

    private Response route(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        Map<String, String> assets = Map.of("/", "index.html", "/index.html", "index.html",
                "/app.js", "app.js", "/styles.css", "styles.css");
        String asset = assets.get(path);
        if (asset != null) {
            if (!exchange.getRequestMethod().equals("GET") && !exchange.getRequestMethod().equals("HEAD")) {
                exchange.getResponseHeaders().set("Allow", "GET, HEAD");
                throw new RequestError(405, "METHOD_NOT_ALLOWED", "Expected GET or HEAD");
            }
            requireEmpty(exchange);
            try (var input = ApiServer.class.getResourceAsStream("/web/" + asset)) {
                if (input == null) throw new IOException("Web asset not packaged");
                String type = asset.endsWith(".js") ? "text/javascript; charset=utf-8"
                        : asset.endsWith(".css") ? "text/css; charset=utf-8" : "text/html; charset=utf-8";
                byte[] bytes = input.readNBytes(262145);
                if (bytes.length > 262144) throw new IOException("Web asset too large");
                return new Response(200, bytes, null, type);
            }
        }
        if (path.equals("/api/downloads")) {
            requireMethod(exchange, "POST");
            String type = exchange.getRequestHeaders().getFirst("Content-Type");
            if (type == null || !type.split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
                throw new RequestError(415, "UNSUPPORTED_MEDIA_TYPE", "Expected application/json");
            }
            FileId id;
            try {
                id = ApiJsonCodec.downloadRequest(readMetadata(exchange));
            } catch (IOException exception) {
                throw new RequestError(400, "BAD_REQUEST", "Invalid UTF-8 JSON");
            }
            Manifest local = verifiedLocal(id);
            if (local == null) requireNetwork();
            var job = jobs.requestDownload(id, local);
            return job(job.state() == JobRegistry.State.COMPLETE ? 200 : 202, job);
        }
        String[] parts = path.split("/", -1);
        if (parts.length == 5 && parts[1].equals("api") && parts[2].equals("files")
                && parts[4].equals("content")) {
            requireMethod(exchange, "GET");
            requireEmpty(exchange);
            FileId id = new FileId(parts[3]);
            return new Response(200, null, commits.openVerifiedRead(id));
        }
        if (parts.length >= 4 && parts[1].equals("api") && parts[2].equals("jobs")) {
            UUID id = parseJobId(parts[3]);
            if (parts.length == 4) {
                requireMethod(exchange, "GET");
                requireEmpty(exchange);
                byte[] upload = uploads == null ? null : uploads.findJob(id);
                if (upload != null) return new Response(200, upload);
                return job(200, jobs.find(id).orElseThrow());
            }
            if (parts.length == 5 && (parts[4].equals("cancel") || parts[4].equals("resume"))) {
                requireMethod(exchange, "POST");
                requireEmpty(exchange);
                if (uploads != null && uploads.containsJob(id)) {
                    throw new RequestError(409, "UNSUPPORTED_JOB_ACTION",
                            "Cancel/resume is only supported for download jobs");
                }
                if (parts[4].equals("cancel")) {
                    var cancelled = jobs.cancel(id);
                    return job(cancelled.state().terminal() ? 200 : 202, cancelled);
                }
                var previous = jobs.find(id).orElseThrow();
                if (previous.state() != JobRegistry.State.FAILED
                        && previous.state() != JobRegistry.State.CANCELLED
                        && previous.state() != JobRegistry.State.WAITING_USER) {
                    throw new IllegalStateException("Job cannot resume");
                }
                if (verifiedLocal(previous.fileId()) == null) requireNetwork();
                return job(202, jobs.resume(id));
            }
        }
        throw new RequestError(404, "NOT_FOUND", "Endpoint not found");
    }

    private void sendContent(HttpExchange exchange, FileCommitService.ReadLease content) throws IOException {
        Manifest manifest = content.manifest();
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", "application/octet-stream");
        headers.set("Content-Disposition", contentDisposition(manifest.fileName()));
        headers.set("Content-Length", Long.toString(manifest.fileSize()));
        headers.set("Cache-Control", "no-store");
        headers.set("Connection", "close");
        exchange.sendResponseHeaders(200, manifest.fileSize() == 0 ? -1 : manifest.fileSize());
        for (int index = 0; index < manifest.chunkCount(); index++) {
            if (Thread.currentThread().isInterrupted()) {
                throw new java.io.InterruptedIOException("File export interrupted");
            }
            byte[] bytes = content.readChunk(index);
            Thread handler = Thread.currentThread();
            var writeDeadline = deadlines.schedule(handler::interrupt, timeoutMillis, TimeUnit.MILLISECONDS);
            try {
                exchange.getResponseBody().write(bytes);
            } finally {
                writeDeadline.cancel(false);
            }
        }
    }

    static String contentDisposition(String fileName) {
        StringBuilder safe = new StringBuilder();
        for (int index = 0; index < fileName.length(); index++) {
            char character = fileName.charAt(index);
            safe.append(Character.isISOControl(character) || "<>:\"/\\|?*".indexOf(character) >= 0
                    ? '_' : character);
        }
        String name = safe.toString().strip();
        while (name.endsWith(".")) name = name.substring(0, name.length() - 1).stripTrailing();
        if (name.isEmpty()) name = "download.bin";
        StringBuilder ascii = new StringBuilder();
        for (int index = 0; index < name.length(); index++) {
            char character = name.charAt(index);
            ascii.append(character >= 32 && character <= 126 ? character : '_');
        }
        StringBuilder encoded = new StringBuilder();
        char[] hex = "0123456789ABCDEF".toCharArray();
        for (byte value : name.getBytes(StandardCharsets.UTF_8)) {
            int unsigned = Byte.toUnsignedInt(value);
            encoded.append('%').append(hex[unsigned >>> 4]).append(hex[unsigned & 15]);
        }
        return "attachment; filename=\"" + ascii + "\"; filename*=UTF-8''" + encoded;
    }

    private Manifest verifiedLocal(FileId id) throws IOException {
        try {
            return commits.commit(id);
        } catch (NoSuchFileException exception) {
            return null;
        }
    }

    private void requireNetwork() {
        if (!networkReady.getAsBoolean()) {
            throw new RequestError(503, "DHT_UNAVAILABLE", "DHT is not ready for network downloads");
        }
    }

    private byte[] readMetadata(HttpExchange exchange) throws IOException {
        String length = exchange.getRequestHeaders().getFirst("Content-Length");
        if (length != null && Long.parseLong(length) > ApiJsonCodec.MAX_METADATA_BYTES) {
            throw new RequestError(413, "PAYLOAD_TOO_LARGE", "Metadata exceeds 16 KiB");
        }
        byte[] bytes = exchange.getRequestBody().readNBytes(ApiJsonCodec.MAX_METADATA_BYTES + 1);
        if (bytes.length > ApiJsonCodec.MAX_METADATA_BYTES) {
            throw new RequestError(413, "PAYLOAD_TOO_LARGE", "Metadata exceeds 16 KiB");
        }
        return bytes;
    }

    private void requireEmpty(HttpExchange exchange) throws IOException {
        if (exchange.getRequestBody().read() != -1) {
            throw new RequestError(400, "BAD_REQUEST", "Expected an empty body");
        }
    }

    private static UUID parseJobId(String value) {
        UUID id = UUID.fromString(value);
        if (!id.toString().equals(value)) throw new IllegalArgumentException("Invalid UUID");
        return id;
    }

    private static void requireMethod(HttpExchange exchange, String expected) {
        if (!exchange.getRequestMethod().equals(expected)) {
            exchange.getResponseHeaders().set("Allow", expected);
            throw new RequestError(405, "METHOD_NOT_ALLOWED", "Expected " + expected);
        }
    }

    private static Response job(int status, JobRegistry.Snapshot job) throws IOException {
        return new Response(status, ApiJsonCodec.job(job));
    }

    private static Response error(int status, String code, String message) throws IOException {
        return new Response(status, ApiJsonCodec.error(status, code, message));
    }

    @Override
    public void close() {
        HttpServer stopping;
        synchronized (this) {
            if (closed) return;
            closed = true;
            stopping = server;
        }
        if (stopping != null) stopping.stop(0);
        if (uploads != null) uploads.close();
        deadlines.shutdownNow();
        handlers.shutdownNow();
        handlers.close();
        deadlines.close();
    }

    private record Response(int status, byte[] bytes, FileCommitService.ReadLease content, String contentType) {
        private Response(int status, byte[] bytes) {
            this(status, bytes, null, "application/json; charset=utf-8");
        }

        private Response(int status, byte[] bytes, FileCommitService.ReadLease content) {
            this(status, bytes, content, "application/octet-stream");
        }
    }

    private static final class RequestError extends RuntimeException {
        private final int status;
        private final String code;

        private RequestError(int status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }
    }
}
