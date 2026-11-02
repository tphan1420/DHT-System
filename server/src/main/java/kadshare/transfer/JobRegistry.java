package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.FileVerifier;
import kadshare.storage.StorageFullException;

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
    private final DownloadOperation download;
    private final Object lock = new Object();
    private final Map<UUID, Job> jobs = new HashMap<>();
    private final Map<FileId, Job> downloads = new HashMap<>();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private boolean closed;

    public JobRegistry(DhtDownloader downloader) {
        Objects.requireNonNull(downloader, "downloader");
        download = downloader::download;
    }

    JobRegistry(DownloadOperation download) {
        this.download = Objects.requireNonNull(download, "download");
    }

    public Snapshot startDownload(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("Job registry is closed");
            }
            Job existing = downloads.get(fileId);
            if (existing != null) {
                return existing.snapshot;
            }
            return submit(fileId, null);
        }
    }

    public Snapshot requestDownload(FileId fileId, Manifest verifiedLocal) {
        Objects.requireNonNull(fileId, "fileId");
        if (verifiedLocal != null && !fileId.equals(verifiedLocal.fileId())) {
            throw new IllegalArgumentException("Verified result has a different File ID");
        }
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("Job registry is closed");
            }
            Job existing = downloads.get(fileId);
            if (existing != null && !existing.snapshot.state().terminal()) {
                return existing.snapshot;
            }
            if (verifiedLocal != null) {
                if (existing != null && existing.snapshot.state() == State.COMPLETE) {
                    update(existing, State.COMPLETE, verifiedLocal, null);
                    return existing.snapshot;
                }
                Job complete = new Job(fileId);
                update(complete, State.COMPLETE, verifiedLocal, null);
                jobs.put(complete.snapshot.jobId(), complete);
                downloads.put(fileId, complete);
                return complete.snapshot;
            }
            if (existing != null && existing.snapshot.state() != State.COMPLETE) {
                return existing.snapshot;
            }
            return submit(fileId, existing);
        }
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
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("Job registry is closed");
            }
            Job previous = requireJob(jobId);
            if (previous.snapshot.state() != State.FAILED
                    && previous.snapshot.state() != State.CANCELLED) {
                throw new IllegalStateException("Only stopped ordinary downloads can resume");
            }
            Job current = downloads.get(previous.snapshot.fileId());
            if (current != previous) {
                return current.snapshot;
            }
            return submit(previous.snapshot.fileId(), previous);
        }
    }

    private Job requireJob(UUID id) {
        Job job = jobs.get(id);
        if (job == null) {
            throw new NoSuchElementException("Unknown job: " + id);
        }
        return job;
    }

    private Snapshot submit(FileId fileId, Job previous) {
        Job job = new Job(fileId);
        jobs.put(job.snapshot.jobId(), job);
        downloads.put(fileId, job);
        try {
            workers.execute(() -> run(job));
        } catch (RuntimeException exception) {
            jobs.remove(job.snapshot.jobId());
            if (previous == null) {
                downloads.remove(fileId);
            } else {
                downloads.put(fileId, previous);
            }
            throw exception;
        }
        return job.snapshot;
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
            if (closed || job.cancellationRequested) {
                update(job, State.CANCELLED, null, new JobError("CANCELLED", "Download stopped"));
                return;
            }
            job.worker = Thread.currentThread();
            update(job, State.CHECKING_LOCAL, null, null);
        }
        try {
            Manifest manifest = Objects.requireNonNull(download.download(job.snapshot.fileId(), progress -> recordProgress(job, progress)), "result");
            if (!manifest.fileId().equals(job.snapshot.fileId())) {
                throw new IllegalStateException("Download returned a different File ID");
            }
            synchronized (lock) {
                if (closed || job.cancellationRequested || Thread.currentThread().isInterrupted()) {
                    update(job, State.CANCELLED, null, new JobError("CANCELLED", "Download stopped"));
                } else {
                    update(job, State.COMPLETE, manifest, null);
                }
                job.worker = null;
            }
        } catch (Throwable failure) {
            synchronized (lock) {
                State state = State.FAILED;
                String code = "IO_ERROR";
                if (closed || job.cancellationRequested || failure instanceof InterruptedException
                        || failure instanceof InterruptedIOException
                        && Thread.currentThread().isInterrupted()) {
                    state = State.CANCELLED;
                    code = "CANCELLED";
                } else if (failure instanceof FileVerifier.FileHashMismatchException) {
                    state = State.INTEGRITY_FAILED;
                    code = "HASH_MISMATCH";
                } else if (failure instanceof Downloader.MetadataConflictException) {
                    state = State.INVALID_MANIFEST;
                    code = "INVALID_MANIFEST";
                } else if (failure instanceof DhtDownloader.NoProvidersException) {
                    code = "NO_PROVIDER";
                } else if (failure instanceof StorageFullException) {
                    code = "STORAGE_FULL";
                } else if (failure instanceof TimeoutException) {
                    code = "LOOKUP_TIMEOUT";
                }
                update(job, state, null, new JobError(code, failure.getClass().getSimpleName()));
                job.worker = null;
            }
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (failure instanceof Error error) {
                throw error;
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
        synchronized (lock) {
            Snapshot previous = job.snapshot;
            if (closed || job.cancellationRequested || previous.state().terminal()) {
                return;
            }
            job.snapshot = new Snapshot(previous.jobId(), previous.fileId(),
                    State.valueOf(progress.phase().name()), previous.createdAt(), Instant.now(),
                    null, null, progress.fileSize(), progress.verifiedBytes(),
                    progress.chunksDone(), progress.chunksTotal());
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
            workers.shutdownNow();
        }
        workers.close();
        synchronized (lock) {
            for (Job job : jobs.values()) {
                if (!job.snapshot.state().terminal()) {
                    update(job, State.CANCELLED, null, new JobError("CANCELLED", "Download stopped"));
                }
            }
        }
    }

    public enum State {
        QUEUED, CHECKING_LOCAL, LOOKUP, MANIFEST, DOWNLOADING, VERIFYING,
        COMPLETE, FAILED, CANCEL_REQUESTED, CANCELLED, INVALID_MANIFEST, INTEGRITY_FAILED;

        public boolean terminal() {
            return switch (this) {
                case COMPLETE, FAILED, CANCELLED, INVALID_MANIFEST, INTEGRITY_FAILED -> true;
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
        private Snapshot snapshot;
        private boolean cancellationRequested;
        private Thread worker;

        private Job(FileId fileId) {
            Instant now = Instant.now();
            snapshot = new Snapshot(UUID.randomUUID(), fileId, State.QUEUED, now, now,
                    null, null, null, 0, 0, null);
        }
    }
}
