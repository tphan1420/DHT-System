package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;

import java.io.IOException;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

public final class FileCommitService {
    private final ManifestStore manifestStore;
    private final ChunkStore chunkStore;
    private final FileStateStore fileStateStore;
    private final Object stateLock = new Object();
    private final Set<FileId> committing = new HashSet<>();
    private final Set<FileId> verifiedComplete = new HashSet<>();

    public FileCommitService(ManifestStore manifestStore, ChunkStore chunkStore,
                             FileStateStore fileStateStore) {
        this.manifestStore = Objects.requireNonNull(manifestStore, "manifestStore");
        this.chunkStore = Objects.requireNonNull(chunkStore, "chunkStore");
        this.fileStateStore = Objects.requireNonNull(fileStateStore, "fileStateStore");
    }

    void requireEmptySessionForRecovery() {
        synchronized (stateLock) {
            if (!committing.isEmpty() || !verifiedComplete.isEmpty()) {
                throw new IllegalStateException("Phục hồi phải chạy trước khi phiên nhận tác vụ");
            }
        }
    }

    public Manifest commit(FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            if (!committing.add(fileId)) {
                throw new CommitInProgressException(fileId);
            }
            verifiedComplete.remove(fileId);
        }

        try {
            Manifest manifest = manifestStore.get(fileId);
            persistState(fileId, FileStateStore.State.INCOMPLETE);
            FileVerifier.verify(manifest, chunkStore);
            persistState(fileId, FileStateStore.State.VERIFIED_COMPLETE);
            synchronized (stateLock) {
                verifiedComplete.add(fileId);
            }
            return manifest;
        } finally {
            synchronized (stateLock) {
                committing.remove(fileId);
            }
        }
    }

    private void persistState(FileId fileId, FileStateStore.State state) throws IOException {
        try {
            fileStateStore.write(fileId, state);
        } catch (IOException exception) {
            throw new IOException("Could not persist file state", exception);
        }
    }

    public boolean isVerifiedComplete(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            return verifiedComplete.contains(fileId);
        }
    }

    public static final class CommitInProgressException extends IOException {
        private CommitInProgressException(FileId fileId) {
            super("File đang được xác minh: " + fileId.hex());
        }
    }
}
