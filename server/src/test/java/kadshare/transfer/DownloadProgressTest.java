package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DownloadProgressTest {
    private Manifest manifest(long size) {
        int count = (int) ((size + Manifest.CHUNK_SIZE - 1) / Manifest.CHUNK_SIZE);
        return new Manifest(1, new FileId("a".repeat(64)), size, Manifest.CHUNK_SIZE,
                java.util.Collections.nCopies(count, "b".repeat(64)), "data.bin");
    }

    @Test
    void outOfOrderChunksUseTheirActualSizesAndDuplicatesDoNotCountTwice() {
        var updates = new ArrayList<DownloadProgress>();
        var tracker = new DownloadProgress.Tracker(manifest(600_000), updates::add);
        tracker.chunkVerified(2);
        tracker.chunkVerified(0);
        tracker.chunkVerified(2);
        assertEquals(2, updates.size());
        assertEquals(75_712, updates.getFirst().verifiedBytes());
        assertEquals(337_856, updates.getLast().verifiedBytes());
        assertEquals(2, updates.getLast().chunksDone());
        tracker.chunkVerified(1);
        tracker.publish(DownloadProgress.Phase.VERIFYING);
        assertEquals(600_000, updates.getLast().verifiedBytes());
        assertEquals(DownloadProgress.Phase.VERIFYING, updates.getLast().phase());
        assertThrows(IndexOutOfBoundsException.class, () -> tracker.chunkVerified(3));
    }

    @Test
    void concurrentCallbacksPublishMonotonicCountersWithNoLostUpdates() throws Exception {
        var updates = new ArrayList<DownloadProgress>();
        Manifest manifest = manifest(9L * Manifest.CHUNK_SIZE + 2);
        var tracker = new DownloadProgress.Tracker(manifest, updates::add);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new ArrayList<java.util.concurrent.Future<?>>();
            for (int index = 0; index < 100; index++) {
                int chunk = index % 10;
                futures.add(workers.submit(() -> tracker.chunkVerified(chunk)));
            }
            for (var future : futures) {
                future.get(1, TimeUnit.SECONDS);
            }
        }
        assertEquals(10, updates.size());
        long previous = 0;
        for (int index = 0; index < updates.size(); index++) {
            assertEquals(index + 1, updates.get(index).chunksDone());
            assertTrue(updates.get(index).verifiedBytes() > previous);
            previous = updates.get(index).verifiedBytes();
        }
        assertEquals(manifest.fileSize(), previous);
    }

    @Test
    void unknownSizeDiffersFromEmptyFileAndInvalidCountersAreRejected() {
        var unknown = DownloadProgress.phase(DownloadProgress.Phase.LOOKUP);
        assertNull(unknown.fileSize());
        assertNull(unknown.chunksTotal());
        Manifest empty = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0,
                Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        var verified = DownloadProgress.verified(empty);
        assertEquals(0L, verified.fileSize());
        assertEquals(0, verified.chunksTotal());
        assertEquals(0, verified.verifiedBytes());
        assertThrows(IllegalArgumentException.class,
                () -> new DownloadProgress(DownloadProgress.Phase.LOOKUP, null, 1, 0, null));
        assertThrows(IllegalArgumentException.class,
                () -> new DownloadProgress(DownloadProgress.Phase.DOWNLOADING, 100L, 101, 1, 1));
    }
}
