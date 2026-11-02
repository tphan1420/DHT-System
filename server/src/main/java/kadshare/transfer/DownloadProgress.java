package kadshare.transfer;

import kadshare.model.Manifest;

import java.util.BitSet;
import java.util.Objects;
import java.util.function.Consumer;

public record DownloadProgress(Phase phase, Long fileSize, long verifiedBytes,
                               int chunksDone, Integer chunksTotal) {
    public DownloadProgress {
        Objects.requireNonNull(phase, "phase");
        if (verifiedBytes < 0 || chunksDone < 0
                || (fileSize == null) != (chunksTotal == null)) {
            throw new IllegalArgumentException("Invalid progress counters");
        }
        if (fileSize == null) {
            if (verifiedBytes != 0 || chunksDone != 0) {
                throw new IllegalArgumentException("Unknown manifest cannot have verified content");
            }
        } else if (fileSize < 0 || fileSize > Manifest.MAX_FILE_SIZE
                || chunksTotal != (fileSize + Manifest.CHUNK_SIZE - 1) / Manifest.CHUNK_SIZE
                || verifiedBytes > fileSize || chunksDone > chunksTotal) {
            throw new IllegalArgumentException("Progress exceeds manifest limits");
        }
    }

    public static DownloadProgress phase(Phase phase) {
        return new DownloadProgress(phase, null, 0, 0, null);
    }

    static DownloadProgress verified(Manifest manifest) {
        return new DownloadProgress(Phase.VERIFYING, manifest.fileSize(), manifest.fileSize(),
                manifest.chunkCount(), manifest.chunkCount());
    }

    public enum Phase {
        CHECKING_LOCAL, LOOKUP, MANIFEST, DOWNLOADING, VERIFYING
    }

    static final class Tracker {
        private final Manifest manifest;
        private final Consumer<DownloadProgress> observer;
        private final BitSet verified = new BitSet();
        private long bytes;

        Tracker(Manifest manifest, Consumer<DownloadProgress> observer) {
            this.manifest = Objects.requireNonNull(manifest, "manifest");
            this.observer = Objects.requireNonNull(observer, "observer");
        }

        synchronized void publish(Phase phase) {
            observer.accept(new DownloadProgress(phase, manifest.fileSize(), bytes,
                    verified.cardinality(), manifest.chunkCount()));
        }

        synchronized void chunkVerified(int index) {
            int size = manifest.expectedChunkSize(index);
            if (!verified.get(index)) {
                verified.set(index);
                bytes += size;
                publish(Phase.DOWNLOADING);
            }
        }
    }
}
