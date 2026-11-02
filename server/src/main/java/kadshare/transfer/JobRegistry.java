package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.FileVerifier;
import kadshare.storage.StorageFullException;
import kadshare.storage.DownloadJobStore;
import kadshare.storage.ManifestStore;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import java.io.InterruptedIOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

public final class JobRegistry implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(JobRegistry.class.getName());
    private final DownloadOperation download;
    private final DownloadJobStore store;
    private final Object lock = new Object();
    private final Map<UUID, Job> jobs = new HashMap<>();
    private final Map<FileId, Job> downloads = new HashMap<>();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private boolean closed;
    private boolean recovering;
    private boolean recoveryCompleted;

    public JobRegistry(DhtDownloader downloader) {
        this(downloader, null);
    }

    public JobRegistry(DhtDownloader downloader, DownloadJobStore store) {
        Objects.requireNonNull(downloader, "downloader");
        download = downloader::download;
        this.store = store;
        recoveryCompleted = store == null;
    }

    JobRegistry(DownloadOperation download) {
        this(download, null);
    }

    JobRegistry(DownloadOperation download, DownloadJobStore store) {
        this.download = Objects.requireNonNull(download, "download");
        this.store = store;
        recoveryCompleted = store == null;
    }

    public Snapshot startDownload(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        Job job;
        boolean created;
        synchronized (lock) {
            requireOpen();
            job = downloads.get(fileId);
            created = job == null;
            if (created) job = reserve(fileId, null);
        }
        return created ? admit(job, null, true) : awaitExisting(job);
    }

    public Snapshot requestDownload(FileId fileId, Manifest verifiedLocal) {
        Objects.requireNonNull(fileId, "fileId");
        if (verifiedLocal != null && !fileId.equals(verifiedLocal.fileId())) {
            throw new IllegalArgumentException("Verified result has a different File ID");
        }
        Job previous;
        Job job;
        synchronized (lock) {
            requireOpen();
            previous = downloads.get(fileId);
            if (previous != null && (!previous.snapshot.state().terminal()
                    || verifiedLocal == null && previous.snapshot.state() != State.COMPLETE
                    || verifiedLocal != null && previous.snapshot.state() == State.COMPLETE)) {
                job = previous;
            } else {
                job = reserve(fileId, previous);
                if (verifiedLocal != null) update(job, State.COMPLETE, verifiedLocal, null);
            }
        }
        if (job == previous) return awaitExisting(job);
        return admit(job, previous, verifiedLocal == null);
    }

    private void requireOpen() {
        if (closed || recovering || !recoveryCompleted) throw new IllegalStateException("Job registry is not accepting jobs");
    }

    public Snapshot cancel(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        synchronized (lock) {
            Job job = requireJob(jobId);
            if (job.snapshot.state().terminal() || job.cancellationRequested) {
                return job.snapshot;
            }
            job.cancellationRequested = true;
            update(job, State.CANCEL_REQUESTED, null, null);
            if (job.worker != null) {
                job.worker.interrupt();
            }
            return job.snapshot;
        }
    }

    public Snapshot resume(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        Job previous;
        Job current;
        boolean created;
        synchronized (lock) {
            requireOpen();
            previous = requireJob(jobId);
            if (previous.snapshot.state() != State.FAILED
                    && previous.snapshot.state() != State.CANCELLED
                    && previous.snapshot.state() != State.WAITING_USER) {
                throw new IllegalStateException("Only stopped ordinary downloads can resume");
            }
            current = downloads.get(previous.snapshot.fileId());
            created = current == previous;
            if (created) current = reserve(previous.snapshot.fileId(), previous);
        }
        return created ? admit(current, previous, true) : awaitExisting(current);
    }

    private Job requireJob(UUID id) {
        Job job = jobs.get(id);
        if (job == null) {
            throw new NoSuchElementException("Unknown job: " + id);
        }
        return job;
    }

    private Job reserve(FileId fileId, Job previous) {
        long generation = previous == null ? 1 : Math.incrementExact(previous.identity.generation());
        Job job = new Job(new DownloadJobStore.Entry(UUID.randomUUID(), fileId, generation,
                Instant.now(), DownloadJobStore.Outcome.PENDING));
        jobs.put(job.snapshot.jobId(), job);
        downloads.put(fileId, job);
        return job;
    }

    private Snapshot admit(Job job, Job previous, boolean runDownload) {
        Snapshot initial = job.snapshot;
        try {
            if (store != null) store.create(job.identity.withOutcome(runDownload
                    ? DownloadJobStore.Outcome.PENDING : DownloadJobStore.Outcome.COMPLETE));
            synchronized (lock) {
                if (closed) throw new IllegalStateException("Job registry is closed");
                if (runDownload) workers.execute(() -> run(job));
                job.admitted.complete(null);
            }
            if (!runDownload) logSnapshot(initial);
            return initial;
        } catch (IOException | RuntimeException exception) {
            synchronized (lock) {
                jobs.remove(job.snapshot.jobId());
                if (downloads.get(job.identity.fileId()) == job) {
                    if (previous == null) downloads.remove(job.identity.fileId());
                    else downloads.put(job.identity.fileId(), previous);
                }
                job.admitted.completeExceptionally(exception);
            }
            if (exception instanceof IOException failure) throw new UncheckedIOException(failure);
            throw (RuntimeException) exception;
        }
    }

    private Snapshot awaitExisting(Job job) {
        try {
            job.admitted.get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            InterruptedIOException failure = new InterruptedIOException("Interrupted while recording job");
            failure.initCause(exception);
            throw new UncheckedIOException(failure);
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof IOException failure) throw new UncheckedIOException(failure);
            if (exception.getCause() instanceof RuntimeException failure) throw failure;
            throw new IllegalStateException("Job admission failed", exception.getCause());
        }
        synchronized (lock) {
            return job.snapshot;
        }
    }

    public Optional<Snapshot> find(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        synchronized (lock) {
            Job job = jobs.get(jobId);
            return job == null ? Optional.empty() : Optional.of(job.snapshot);
        }
    }

    private void run(Job job) {
        synchronized (lock) {
            if (!closed && !job.cancellationRequested) {
                job.worker = Thread.currentThread();
                update(job, State.CHECKING_LOCAL, null, null);
            }
        }
        if (job.worker == null) {
            finish(job, State.CANCELLED, null, new JobError("CANCELLED", "Download stopped"));
            return;
        }
        LOG.log(System.Logger.Level.INFO, "DOWNLOAD job=" + job.identity.jobId()
                + " event=STARTED file=" + job.identity.fileId().hex());
        try {
            Manifest manifest = Objects.requireNonNull(download.download(job.identity.fileId(),
                    progress -> recordProgress(job, progress)), "result");
            if (!manifest.fileId().equals(job.identity.fileId())) {
                throw new IllegalStateException("Download returned a different File ID");
            }
            finish(job, State.COMPLETE, manifest, null);
        } catch (Throwable failure) {
            State state = State.FAILED;
            String code = "IO_ERROR";
            if (failure instanceof FileVerifier.FileHashMismatchException) {
                state = State.INTEGRITY_FAILED;
                code = "HASH_MISMATCH";
            } else if (failure instanceof Downloader.MetadataConflictException) {
                state = State.INVALID_MANIFEST;
                code = "INVALID_MANIFEST";
            } else if (failure instanceof InterruptedException
                    || failure instanceof InterruptedIOException && Thread.currentThread().isInterrupted()) {
                state = State.CANCELLED;
                code = "CANCELLED";
            } else if (failure instanceof DhtDownloader.NoProvidersException) {
                code = "NO_PROVIDER";
            } else if (failure instanceof StorageFullException) {
                code = "STORAGE_FULL";
            } else if (failure instanceof TimeoutException) {
                code = "LOOKUP_TIMEOUT";
            }
            finish(job, state, null, new JobError(code, failure.getClass().getSimpleName()));
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            if (failure instanceof Error error) throw error;
        }
    }

    private State stoppedState(Job job, State candidate) {
        if (candidate == State.INVALID_MANIFEST || candidate == State.INTEGRITY_FAILED) return candidate;
        return closed || job.cancellationRequested || Thread.currentThread().isInterrupted()
                ? State.CANCELLED : candidate;
    }

    private void finish(Job job, State candidate, Manifest result, JobError error) {
        while (true) {
            synchronized (lock) {
                candidate = stoppedState(job, candidate);
            }
            if (candidate == State.CANCELLED) {
                result = null;
                error = new JobError("CANCELLED", "Download stopped");
            }
            IOException persistenceFailure = null;
            if (store != null) {
                boolean interrupted = Thread.interrupted();
                try {
                    store.update(job.identity.withOutcome(DownloadJobStore.Outcome.valueOf(candidate.name())));
                } catch (IOException exception) {
                    persistenceFailure = exception;
                } catch (RuntimeException exception) {
                    persistenceFailure = new IOException("Could not persist download job", exception);
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
            }
            if (persistenceFailure != null) {
                System.err.println("Could not persist download job " + job.identity.jobId());
            }
            Snapshot finished;
            synchronized (lock) {
                if (persistenceFailure != null) {
                    if (candidate != State.INVALID_MANIFEST && candidate != State.INTEGRITY_FAILED) {
                        candidate = stoppedState(job, State.FAILED);
                        error = new JobError(persistenceFailure instanceof StorageFullException
                                ? "STORAGE_FULL" : "IO_ERROR", "Could not persist job outcome");
                        result = null;
                    }
                } else if (stoppedState(job, candidate) != candidate) {
                    candidate = State.CANCELLED;
                    continue;
                }
                update(job, candidate, result, error);
                job.worker = null;
                finished = job.snapshot;
            }
            logSnapshot(finished);
            return;
        }
    }

    public RecoveryReport recover(ManifestStore manifests, ChunkStore chunks, FileCommitService commits)
            throws IOException {
        synchronized (lock) {
            if (store == null || closed || recovering || recoveryCompleted || !jobs.isEmpty()) {
                throw new IllegalStateException("Job recovery must run before accepting jobs");
            }
            recovering = true;
        }
        try {
            DownloadJobRecovery.Result result = DownloadJobRecovery.restore(store, manifests, chunks, commits);
            synchronized (lock) {
                if (closed) throw new IllegalStateException("Job registry is closed");
                for (DownloadJobRecovery.Restored restored : result.jobs()) {
                    Job job = new Job(restored.entry());
                    job.snapshot = restored.snapshot();
                    job.admitted.complete(null);
                    jobs.put(job.identity.jobId(), job);
                    Job current = downloads.get(job.identity.fileId());
                    if (current == null || current.identity.generation() < job.identity.generation()
                            || current.identity.generation() == job.identity.generation()
                            && current.identity.jobId().compareTo(job.identity.jobId()) < 0) {
                        downloads.put(job.identity.fileId(), job);
                    }
                }
                recoveryCompleted = true;
            }
            return new RecoveryReport(result.jobs().size(), result.ignoredFiles());
        } finally {
            synchronized (lock) {
                recovering = false;
            }
        }
    }

    private void update(Job job, State state, Manifest result, JobError error) {
        Snapshot previous = job.snapshot;
        job.snapshot = new Snapshot(previous.jobId(), previous.fileId(), state,
                previous.createdAt(), Instant.now(), result, error,
                result == null ? previous.fileSize() : Long.valueOf(result.fileSize()),
                result == null ? previous.verifiedBytes() : result.fileSize(),
                result == null ? previous.chunksDone() : result.chunkCount(),
                result == null ? previous.chunksTotal() : Integer.valueOf(result.chunkCount()));
    }

    private void recordProgress(Job job, DownloadProgress progress) {
        Objects.requireNonNull(progress, "progress");
        Snapshot changed = null;
        synchronized (lock) {
            Snapshot previous = job.snapshot;
            if (closed || job.cancellationRequested || previous.state().terminal()) {
                return;
            }
            job.snapshot = new Snapshot(previous.jobId(), previous.fileId(),
                    State.valueOf(progress.phase().name()), previous.createdAt(), Instant.now(),
                    null, null, progress.fileSize(), progress.verifiedBytes(),
                    progress.chunksDone(), progress.chunksTotal());
            if (previous.state() != job.snapshot.state()) changed = job.snapshot;
        }
        if (changed != null) logSnapshot(changed);
    }

    private static void logSnapshot(Snapshot snapshot) {
        LOG.log(snapshot.error() == null ? System.Logger.Level.INFO : System.Logger.Level.WARNING,
                "DOWNLOAD job=" + snapshot.jobId() + " file=" + snapshot.fileId().hex()
                        + " state=" + snapshot.state() + " verifiedBytes=" + snapshot.verifiedBytes()
                        + " chunks=" + snapshot.chunksDone() + "/" + snapshot.chunksTotal()
                        + (snapshot.error() == null ? "" : " error=" + snapshot.error().code()));
    }

    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
            workers.shutdownNow();
        }
        workers.close();
        List<Job> unfinished;
        synchronized (lock) {
            unfinished = jobs.values().stream().filter(job -> !job.snapshot.state().terminal()).toList();
        }
        for (Job job : unfinished) {
            finish(job, State.CANCELLED, null, new JobError("CANCELLED", "Download stopped"));
        }
    }

    public record RecoveryReport(int restoredJobs, List<String> ignoredFiles) {
        public RecoveryReport { ignoredFiles = List.copyOf(ignoredFiles); }
    }

    public enum State {
        QUEUED, CHECKING_LOCAL, LOOKUP, MANIFEST, DOWNLOADING, VERIFYING,
        COMPLETE, FAILED, CANCEL_REQUESTED, CANCELLED, WAITING_USER, INVALID_MANIFEST, INTEGRITY_FAILED;

        public boolean terminal() {
            return switch (this) {
                case COMPLETE, FAILED, CANCELLED, WAITING_USER, INVALID_MANIFEST, INTEGRITY_FAILED -> true;
                default -> false;
            };
        }
    }

    public record JobError(String code, String message) {
    }

    public record Snapshot(UUID jobId, FileId fileId, State state, Instant createdAt,
                           Instant updatedAt, Manifest result, JobError error,
                           Long fileSize, long verifiedBytes, int chunksDone, Integer chunksTotal) {
    }

    @FunctionalInterface
    interface DownloadOperation {
        Manifest download(FileId fileId, Consumer<DownloadProgress> observer) throws Exception;
    }

    private static final class Job {
        private final DownloadJobStore.Entry identity;
        private final CompletableFuture<Void> admitted = new CompletableFuture<>();
        private Snapshot snapshot;
        private boolean cancellationRequested;
        private Thread worker;

        private Job(DownloadJobStore.Entry identity) {
            this.identity = identity;
            snapshot = new Snapshot(identity.jobId(), identity.fileId(), State.QUEUED,
                    identity.createdAt(), identity.createdAt(), null, null, null, 0, 0, null);
        }
    }
}
