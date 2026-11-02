package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.ManifestStore;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.nio.file.NoSuchFileException;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

public final class Downloader {
    private static final int MAX_ATTEMPTS = 3;
    private final ManifestStore manifests;
    private final ChunkStore chunks;
    private final FileCommitService commits;
    private final ChunkClient client;
    private final DownloadScheduler scheduler;
    private final Object activeLock = new Object();
    private final Set<FileId> activeFiles = new HashSet<>();

    public Downloader(ManifestStore manifests, ChunkStore chunks,
                      FileCommitService commits, ChunkClient client) {
        this(manifests, chunks, commits, client, new DownloadScheduler());
    }

    public Downloader(ManifestStore manifests, ChunkStore chunks, FileCommitService commits,
                      ChunkClient client, DownloadScheduler scheduler) {
        this.manifests = Objects.requireNonNull(manifests, "manifests");
        this.chunks = Objects.requireNonNull(chunks, "chunks");
        this.commits = Objects.requireNonNull(commits, "commits");
        this.client = Objects.requireNonNull(client, "client");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    public Manifest download(InetSocketAddress peer, FileId fileId) throws IOException {
        return download(List.of(Objects.requireNonNull(peer, "peer")), fileId);
    }

    public Manifest download(List<InetSocketAddress> peers, FileId fileId) throws IOException {
        return download(peers, fileId, progress -> { });
    }

    public Manifest download(List<InetSocketAddress> peers, FileId fileId,
                             Consumer<DownloadProgress> observer) throws IOException {
        Objects.requireNonNull(observer, "observer");
        Objects.requireNonNull(peers, "peers");
        Objects.requireNonNull(fileId, "fileId");
        List<InetSocketAddress> sources = List.copyOf(new LinkedHashSet<>(peers));
        Sources selection = new Sources(sources);
        synchronized (activeLock) {
            if (!activeFiles.add(fileId)) {
                throw new DownloadInProgressException(fileId);
            }
        }
        try {
            requireNotInterrupted();
            try {
                Manifest local = commits.commit(fileId);
                observer.accept(DownloadProgress.verified(local));
                return local;
            } catch (NoSuchFileException exception) {
            }
            if (sources.isEmpty()) {
                throw new IllegalArgumentException("At least one peer is required");
            }
            observer.accept(DownloadProgress.phase(DownloadProgress.Phase.MANIFEST));
            Manifest remote = fetchManifest(selection, fileId);
            if (manifests.put(remote) == ManifestStore.PutResult.CONFLICT) {
                throw new MetadataConflictException(fileId);
            }
            Manifest accepted = manifests.get(fileId);
            DownloadProgress.Tracker progress = new DownloadProgress.Tracker(accepted, observer);
            progress.publish(DownloadProgress.Phase.DOWNLOADING);
            List<Callable<Void>> tasks = new ArrayList<>();
            selection.reset();
            for (int index = 0; index < accepted.chunkCount(); index++) {
                try {
                    chunks.readVerified(accepted, index);
                    progress.chunkVerified(index);
                } catch (NoSuchFileException exception) {
                    int chunkIndex = index;
                    tasks.add(() -> {
                        fetchChunk(selection, accepted, chunkIndex);
                        progress.chunkVerified(chunkIndex);
                        return null;
                    });
                }
            }
            scheduler.run(tasks);
            requireNotInterrupted();
            progress.publish(DownloadProgress.Phase.VERIFYING);
            requireNotInterrupted();
            return commits.commit(fileId);
        } finally {
            synchronized (activeLock) {
                activeFiles.remove(fileId);
            }
        }
    }

    private Manifest fetchManifest(Sources sources, FileId fileId) throws IOException {
        IOException lastFailure = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            requireNotInterrupted();
            InetSocketAddress peer = sources.next();
            if (peer == null) {
                break;
            }
            try {
                return client.getManifest(peer, fileId);
            } catch (IOException exception) {
                if (Thread.currentThread().isInterrupted()) {
                    throw exception;
                }
                sources.fail(peer);
                if (lastFailure != null) {
                    exception.addSuppressed(lastFailure);
                }
                lastFailure = exception;
            }
        }
        if (lastFailure != null) {
            throw lastFailure;
        }
        throw new IOException("No peer is available for the manifest");
    }

    private void fetchChunk(Sources sources, Manifest manifest, int index) throws IOException {
        IOException lastFailure = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            requireNotInterrupted();
            InetSocketAddress peer = sources.next();
            if (peer == null) {
                break;
            }
            try {
                client.getChunk(peer, manifest, index, chunks);
                return;
            } catch (ChunkClient.LocalStorageException exception) {
                throw exception;
            } catch (IOException exception) {
                if (Thread.currentThread().isInterrupted()) {
                    throw exception;
                }
                sources.fail(peer);
                if (lastFailure != null) {
                    exception.addSuppressed(lastFailure);
                }
                lastFailure = exception;
            }
        }
        if (lastFailure != null) {
            throw lastFailure;
        }
        throw new IOException("No peer is available for chunk " + index);
    }

    private static void requireNotInterrupted() throws InterruptedIOException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Download interrupted");
        }
    }

    private static final class Sources {
        private final List<InetSocketAddress> peers;
        private final Set<InetSocketAddress> failed = new HashSet<>();
        private int next;

        private Sources(List<InetSocketAddress> peers) {
            this.peers = peers;
        }

        synchronized InetSocketAddress next() {
            for (int offset = 0; offset < peers.size(); offset++) {
                int index = (next + offset) % peers.size();
                if (!failed.contains(peers.get(index))) {
                    next = (index + 1) % peers.size();
                    return peers.get(index);
                }
            }
            return null;
        }

        synchronized void fail(InetSocketAddress peer) {
            failed.add(peer);
        }

        synchronized void reset() {
            next = 0;
        }
    }

    public static final class DownloadInProgressException extends IOException {
        private DownloadInProgressException(FileId fileId) {
            super("File is already downloading: " + fileId.hex());
        }
    }

    public static final class MetadataConflictException extends IOException {
        private MetadataConflictException(FileId fileId) {
            super("Stored metadata conflicts with peer manifest: " + fileId.hex());
        }
    }
}
