package kadshare.storage;

import kadshare.model.FileId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DownloadJobStoreTest {
    @TempDir Path root;

    private DownloadJobStore.Entry entry() {
        return new DownloadJobStore.Entry(UUID.randomUUID(), new FileId("a".repeat(64)),
                1, Instant.parse("2026-11-02T00:00:00Z"), DownloadJobStore.Outcome.PENDING);
    }

    @Test
    void persistsIdentityAndOutcomeAcrossStoreInstancesWithoutLeavingParts() throws Exception {
        var store = new DownloadJobStore(root);
        var entry = entry();
        store.create(entry);
        assertEquals(entry, new DownloadJobStore(root).load().entries().getFirst());
        store.update(entry.withOutcome(DownloadJobStore.Outcome.INTEGRITY_FAILED));
        assertEquals(DownloadJobStore.Outcome.INTEGRITY_FAILED, store.load().entries().getFirst().outcome());
        try (var files = Files.list(root.resolve("jobs/downloads"))) {
            assertTrue(files.allMatch(file -> file.getFileName().toString().endsWith(".json")));
        }
    }

    @Test
    void doesNotOverwriteAnExistingIdOrAllowIdentityChanges() throws Exception {
        var store = new DownloadJobStore(root);
        var entry = entry();
        store.create(entry);
        assertThrows(java.io.IOException.class, () -> store.create(entry));
        var changed = new DownloadJobStore.Entry(entry.jobId(), new FileId("b".repeat(64)),
                1, entry.createdAt(), DownloadJobStore.Outcome.COMPLETE);
        assertThrows(java.io.IOException.class, () -> store.update(changed));
        assertEquals(entry, store.load().entries().getFirst());
    }

    @Test
    void isolatesMalformedOversizedAndMismatchedRecordsFromValidJobs() throws Exception {
        var store = new DownloadJobStore(root);
        var entry = entry();
        store.create(entry);
        Path folder = root.resolve("jobs/downloads");
        String valid = Files.readString(folder.resolve(entry.jobId() + ".json"));
        String[] invalid = {"{}", valid + "{}", valid.replace("\"generation\":1", "\"generation\":0"),
                valid.replace("\"kind\":\"DOWNLOAD\"", "\"kind\":\"UPLOAD\""),
                valid.replace("\"version\":1", "\"version\":1,\"version\":1"), "x".repeat(4097),
                valid.replace("\"generation\":1", "\"generation\":\"1\"")};
        for (String json : invalid) Files.writeString(folder.resolve(UUID.randomUUID() + ".json"), json);
        Files.write(folder.resolve(UUID.randomUUID() + ".json"), new byte[] {(byte) 0xc3, 0x28});
        Files.writeString(folder.resolve("unfinished.part"), valid);
        var loaded = store.load();
        assertEquals(1, loaded.entries().size());
        assertEquals(8, loaded.ignoredFiles().size());
        assertEquals(entry, loaded.entries().getFirst());
    }
}
