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
import java.util.Objects;
import java.util.Set;

public final class Downloader {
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
        Objects.requireNonNull(peer, "peer");
        Objects.requireNonNull(fileId, "fileId");
        synchronized (activeLock) {
            if (!activeFiles.add(fileId)) {
                throw new DownloadInProgressException(fileId);
            }
        }
        try {
            if (commits.isVerifiedComplete(fileId)) {
                try {
                    return commits.commit(fileId);
                } catch (NoSuchFileException exception) {
                }
            }
            Manifest remote = client.getManifest(peer, fileId);
            if (manifests.put(remote) == ManifestStore.PutResult.CONFLICT) {
                throw new MetadataConflictException(fileId);
            }
            Manifest accepted = manifests.get(fileId);
            for (int index = 0; index < accepted.chunkCount(); index++) {
                try {
                    chunks.readVerified(accepted, index);
                } catch (NoSuchFileException exception) {
                    client.getChunk(peer, accepted, index, chunks);
                }
            }
            return commits.commit(fileId);
        } finally {
            synchronized (activeLock) {
                activeFiles.remove(fileId);
            }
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
