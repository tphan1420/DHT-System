package kadshare.transfer;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;

public final class DownloadScheduler {
    private final int perFileLimit;
    private final Semaphore nodeSlots;

    public DownloadScheduler() {
        this(4, 8);
    }

    public DownloadScheduler(int perFileLimit, int perNodeLimit) {
        if (perFileLimit < 1 || perNodeLimit < 1) {
            throw new IllegalArgumentException("Download limits must be positive");
        }
        this.perFileLimit = perFileLimit;
        nodeSlots = new Semaphore(perNodeLimit, true);
    }

    public void run(List<Callable<Void>> tasks) throws IOException {
        List<Callable<Void>> accepted = List.copyOf(Objects.requireNonNull(tasks, "tasks"));
        if (accepted.isEmpty()) {
            return;
        }
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var completed = new ExecutorCompletionService<Void>(workers);
            Set<Future<Void>> inFlight = new HashSet<>();
            int next = 0;
            try {
                while (next < accepted.size() || !inFlight.isEmpty()) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("Download coordinator interrupted");
                    }
                    while (next < accepted.size() && inFlight.size() < perFileLimit) {
                        Callable<Void> task = accepted.get(next++);
                        inFlight.add(completed.submit(() -> {
                            nodeSlots.acquire();
                            try {
                                if (Thread.currentThread().isInterrupted()) {
                                    throw new InterruptedException("Chunk worker interrupted");
                                }
                                return task.call();
                            } finally {
                                nodeSlots.release();
                            }
                        }));
                    }
                    Future<Void> finished = completed.take();
                    inFlight.remove(finished);
                    finished.get();
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                InterruptedIOException failure = new InterruptedIOException("Download interrupted");
                failure.initCause(exception);
                throw failure;
            } catch (ExecutionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof IOException failure) {
                    throw failure;
                }
                if (cause instanceof RuntimeException failure) {
                    throw failure;
                }
                if (cause instanceof Error failure) {
                    throw failure;
                }
                throw new IOException("Chunk worker failed", cause);
            } finally {
                for (Future<Void> task : inFlight) {
                    task.cancel(true);
                }
            }
        }
    }
}
