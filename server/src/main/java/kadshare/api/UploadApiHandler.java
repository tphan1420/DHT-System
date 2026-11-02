package kadshare.api;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.sun.net.httpserver.HttpExchange;
import kadshare.config.NodeConfig;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.StorageFullException;
import kadshare.transfer.ProviderPublisher;
import kadshare.transfer.UploadService;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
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

/** Owns upload staging and jobs; the shared ApiServer owns the HTTP listener. */
final class UploadApiHandler implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(UploadApiHandler.class.getName());
    private static final JsonFactory JSON = new JsonFactory();
    private final NodeConfig config;
    private final UploadService uploads;
    private final ProviderPublisher publisher;
    private final BooleanSupplier ready;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("http-upload-watchdog").factory());
    private final Map<UUID, Job> jobs = new HashMap<>();
    private final Map<HttpExchange, Reception> receptions = new ConcurrentHashMap<>();
    private final Map<Path, Job> ownedDirectories = new ConcurrentHashMap<>();
    private int active;
    private boolean closed;

    UploadApiHandler(NodeConfig config, UploadService uploads, ProviderPublisher publisher,
                     BooleanSupplier ready) {
        this.config = config;
        this.uploads = uploads;
        this.publisher = publisher;
        this.ready = ready;
        watchdog.scheduleAtFixedRate(this::expireReceptions, 100, 100, TimeUnit.MILLISECONDS);
    }

    void handleUpload(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.getResponseHeaders().set("Allow", "POST");
                sendError(exchange, 405, "METHOD_NOT_ALLOWED");
                return;
            }
            receive(exchange);
        }
    }

    byte[] findJob(UUID id) throws IOException {
        Job job;
        synchronized (this) { job = jobs.get(id); }
        return job == null ? null : job.json();
    }

    synchronized boolean containsJob(UUID id) {
        return jobs.containsKey(id);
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
            LOG.log(System.Logger.Level.INFO, "UPLOAD job=" + job.id + " event=RECEIVING bytes=" + size);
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
            LOG.log(System.Logger.Level.WARNING, "UPLOAD event=REJECTED code=" + failure.getMessage());
            sendError(exchange, failure.status, failure.getMessage());
        } catch (IOException failure) {
            LOG.log(System.Logger.Level.WARNING, "UPLOAD job=" + (job == null ? "-" : job.id)
                    + " event=RECEIVE_FAILED cause=" + failure.getClass().getSimpleName());
            sendError(exchange, failure instanceof EOFException ? 400
                    : StorageFullException.isStorageFull(failure) ? 507 : 500,
                    failure instanceof EOFException ? "INCOMPLETE_UPLOAD" : "IO_ERROR");
        } catch (IllegalArgumentException failure) {
            LOG.log(System.Logger.Level.WARNING, "UPLOAD event=REJECTED code=INVALID_FILE_NAME");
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
            LOG.log(System.Logger.Level.INFO, "UPLOAD job=" + job.id + " event=PROCESSING");
            Manifest manifest = uploads.store(directory.resolve("source"), name, directory.resolve("chunks"));
            synchronized (job) { job.manifest = manifest; }
            LOG.log(System.Logger.Level.INFO, "UPLOAD job=" + job.id + " event=VERIFIED file="
                    + manifest.fileId().hex() + " bytes=" + job.size + " chunks=" + manifest.chunkCount());
            ProviderPublisher.Result result = publisher.publish(manifest.fileId());
            synchronized (job) { job.announce = result; job.state = "COMPLETE"; }
            LOG.log(result.error() == null ? System.Logger.Level.INFO : System.Logger.Level.WARNING,
                    "UPLOAD job=" + job.id + " event=ANNOUNCE file=" + manifest.fileId().hex()
                            + " state=" + result.state() + " peers=" + result.succeeded() + "/" + result.attempted());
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
                String state;
                String error;
                synchronized (job) { state = job.state; error = job.error; }
                LOG.log(error == null ? System.Logger.Level.INFO : System.Logger.Level.WARNING,
                        "UPLOAD job=" + job.id + " event=FINISHED state=" + state
                                + (error == null ? "" : " error=" + error));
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
