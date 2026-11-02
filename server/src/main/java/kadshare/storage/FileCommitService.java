package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;

import java.io.IOException;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class FileCommitService {
    private final ManifestStore manifestStore;
    private final ChunkStore chunkStore;
    private final FileStateStore fileStateStore;
    private final Object stateLock = new Object();
    private final Set<FileId> committing = new HashSet<>();
    private final Set<FileId> verifiedComplete = new HashSet<>();
    private final Set<FileId> invalidatedDuringCommit = new HashSet<>();
    private final Map<FileId, Integer> readers = new HashMap<>();

    public FileCommitService(ManifestStore manifestStore, ChunkStore chunkStore,
                             FileStateStore fileStateStore) {
        this.manifestStore = Objects.requireNonNull(manifestStore, "manifestStore");
        this.chunkStore = Objects.requireNonNull(chunkStore, "chunkStore");
        this.fileStateStore = Objects.requireNonNull(fileStateStore, "fileStateStore");
    }

    void requireEmptySessionForRecovery() {
        synchronized (stateLock) {
            if (!committing.isEmpty() || !verifiedComplete.isEmpty() || !readers.isEmpty()) {
                throw new IllegalStateException("Phục hồi phải chạy trước khi phiên nhận tác vụ");
            }
        }
    }

    public Manifest commit(FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            if (readers.containsKey(fileId) || !committing.add(fileId)) {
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
                if (invalidatedDuringCommit.contains(fileId)) {
                    throw new IOException("File invalidated during verification");
                }
                verifiedComplete.add(fileId);
            }
            return manifest;
        } finally {
            synchronized (stateLock) {
                committing.remove(fileId);
                invalidatedDuringCommit.remove(fileId);
            }
        }
    }

    public ReadLease openVerifiedRead(FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        Manifest manifest;
        try {
            manifest = manifestStore.get(fileId);
        } catch (IOException exception) {
            invalidate(fileId);
            throw exception;
        }
        synchronized (stateLock) {
            if (committing.contains(fileId)) throw new CommitInProgressException(fileId);
            if (!verifiedComplete.contains(fileId)) throw new FileNotReadyException(fileId);
            readers.merge(fileId, 1, Integer::sum);
        }
        ReadLease lease = new ReadLease(manifest);
        try {
            FileVerifier.verify(manifest, chunkStore);
            return lease;
        } catch (IOException | RuntimeException | Error exception) {
            invalidate(fileId);
            lease.close();
            throw exception;
        }
    }

    public boolean hasActiveReaders(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            return readers.containsKey(fileId);
        }
    }

    public final class ReadLease implements AutoCloseable {
        private final Manifest manifest;
        private boolean closed;

        private ReadLease(Manifest manifest) {
            this.manifest = manifest;
        }

        public Manifest manifest() {
            synchronized (stateLock) {
                if (closed) throw new IllegalStateException("Read lease is closed");
                return manifest;
            }
        }

        public byte[] readChunk(int index) throws IOException {
            Manifest current = manifest();
            try {
                return chunkStore.readVerified(current, index);
            } catch (IOException exception) {
                invalidate(current.fileId());
                throw exception;
            }
        }

        @Override
        public void close() {
            synchronized (stateLock) {
                if (closed) return;
                closed = true;
                int count = readers.get(manifest.fileId());
                if (count == 1) readers.remove(manifest.fileId());
                else readers.put(manifest.fileId(), count - 1);
            }
        }
    }

    public static final class FileNotReadyException extends IOException {
        private FileNotReadyException(FileId fileId) {
            super("File is not verified complete: " + fileId.hex());
        }
    }

    private void persistState(FileId fileId, FileStateStore.State state) throws IOException {
        try {
            fileStateStore.write(fileId, state);
        } catch (IOException exception) {
            if (exception instanceof StorageFullException) throw exception;
            throw new IOException("Could not persist file state", exception);
        }
    }

    public boolean isVerifiedComplete(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            return verifiedComplete.contains(fileId);
        }
    }

    /** Copy under the state lock so DHT callers can iterate without holding it during I/O. */
    public Set<FileId> verifiedCompleteKeys() {
        synchronized (stateLock) {
            return Set.copyOf(verifiedComplete);
        }
    }

    public void invalidate(FileId fileId) {
        Objects.requireNonNull(fileId, "fileId");
        synchronized (stateLock) {
            verifiedComplete.remove(fileId);
            if (committing.contains(fileId)) invalidatedDuringCommit.add(fileId);
        }
    }

    public static final class CommitInProgressException extends IOException {
        private CommitInProgressException(FileId fileId) {
            super("File đang được xác minh: " + fileId.hex());
        }
    }
}
