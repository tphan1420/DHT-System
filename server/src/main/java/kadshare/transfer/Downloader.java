package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.protocol.tcp.ChunkClient;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.ManifestStore;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.NoSuchFileException;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class Downloader {
    private static final int MAX_ATTEMPTS = 3;
    private final ManifestStore manifests;
    private final ChunkStore chunks;
    private final FileCommitService commits;
    private final ChunkClient client;
    private final Object activeLock = new Object();
    private final Set<FileId> activeFiles = new HashSet<>();

    public Downloader(ManifestStore manifests, ChunkStore chunks,
                      FileCommitService commits, ChunkClient client) {
        this.manifests = Objects.requireNonNull(manifests, "manifests");
        this.chunks = Objects.requireNonNull(chunks, "chunks");
        this.commits = Objects.requireNonNull(commits, "commits");
        this.client = Objects.requireNonNull(client, "client");
    }

    public Manifest download(InetSocketAddress peer, FileId fileId) throws IOException {
        return download(List.of(Objects.requireNonNull(peer, "peer")), fileId);
    }

    public Manifest download(List<InetSocketAddress> peers, FileId fileId) throws IOException {
        Objects.requireNonNull(peers, "peers");
        Objects.requireNonNull(fileId, "fileId");
        List<InetSocketAddress> sources = List.copyOf(new LinkedHashSet<>(peers));
        Set<InetSocketAddress> failed = new HashSet<>();
        synchronized (activeLock) {
            if (!activeFiles.add(fileId)) {
                throw new DownloadInProgressException(fileId);
            }
        }
        try {
            try {
                return commits.commit(fileId);
            } catch (NoSuchFileException exception) {
                // Local bytes may be complete even if the previous session never committed them.
            }
            if (sources.isEmpty()) {
                throw new IllegalArgumentException("At least one peer is required");
            }
            Manifest remote = fetchManifest(sources, failed, fileId);
            if (manifests.put(remote) == ManifestStore.PutResult.CONFLICT) {
                throw new MetadataConflictException(fileId);
            }
            Manifest accepted = manifests.get(fileId);
            int nextSource = 0;
            for (int index = 0; index < accepted.chunkCount(); index++) {
                try {
                    chunks.readVerified(accepted, index);
                } catch (NoSuchFileException exception) {
                    nextSource = fetchChunk(sources, failed, nextSource, accepted, index);
                }
            }
            return commits.commit(fileId);
        } finally {
            synchronized (activeLock) {
                activeFiles.remove(fileId);
            }
        }
    }

    private Manifest fetchManifest(List<InetSocketAddress> peers, Set<InetSocketAddress> failed,
                                   FileId fileId) throws IOException {
        IOException lastFailure = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            int selected = selectSource(peers, failed, 0);
            if (selected < 0) {
                break;
            }
            InetSocketAddress peer = peers.get(selected);
            try {
                return client.getManifest(peer, fileId);
            } catch (IOException exception) {
                failed.add(peer);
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

    private int fetchChunk(List<InetSocketAddress> peers, Set<InetSocketAddress> failed,
                           int start, Manifest manifest, int index) throws IOException {
        IOException lastFailure = null;
        int next = start;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            int selected = selectSource(peers, failed, next);
            if (selected < 0) {
                break;
            }
            InetSocketAddress peer = peers.get(selected);
            next = (selected + 1) % peers.size();
            try {
                client.getChunk(peer, manifest, index, chunks);
                return next;
            } catch (ChunkClient.LocalStorageException exception) {
                throw exception;
            } catch (IOException exception) {
                failed.add(peer);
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

    private static int selectSource(List<InetSocketAddress> peers, Set<InetSocketAddress> failed,
                                    int start) {
        for (int offset = 0; offset < peers.size(); offset++) {
            int index = (start + offset) % peers.size();
            if (!failed.contains(peers.get(index))) {
                return index;
            }
        }
        return -1;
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
