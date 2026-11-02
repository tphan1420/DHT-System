package kadshare.transfer;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.storage.ChunkStore;
import kadshare.storage.DownloadJobStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.ManifestStore;

import java.io.IOException;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

final class DownloadJobRecovery {
    private DownloadJobRecovery() { }

    static Result restore(DownloadJobStore store, ManifestStore manifests, ChunkStore chunks,
                          FileCommitService commits) throws IOException {
        var loaded = store.load();
        Map<FileId, DownloadJobStore.Entry> latest = new HashMap<>();
        for (var entry : loaded.entries()) {
            latest.merge(entry.fileId(), entry, (first, second) ->
                    first.generation() > second.generation() || first.generation() == second.generation()
                    && first.jobId().compareTo(second.jobId()) > 0 ? first : second);
        }
        Map<FileId, Health> healthByFile = new HashMap<>();
        List<Restored> jobs = new ArrayList<>();
        for (var entry : loaded.entries()) {
            Health health = healthByFile.computeIfAbsent(entry.fileId(),
                    id -> inspect(id, manifests, chunks, commits));
            JobRegistry.State state = health.state();
            if (health.state() == JobRegistry.State.INVALID_MANIFEST
                    || health.state() == JobRegistry.State.INTEGRITY_FAILED) {
                state = health.state();
            } else if (entry.outcome() == DownloadJobStore.Outcome.INVALID_MANIFEST
                    || entry.outcome() == DownloadJobStore.Outcome.INTEGRITY_FAILED) {
                state = JobRegistry.State.valueOf(entry.outcome().name());
            } else if (!entry.jobId().equals(latest.get(entry.fileId()).jobId())
                    && (entry.outcome() == DownloadJobStore.Outcome.FAILED
                    || entry.outcome() == DownloadJobStore.Outcome.CANCELLED)) {
                state = JobRegistry.State.valueOf(entry.outcome().name());
            }
            JobRegistry.JobError error = switch (state) {
                case COMPLETE -> null;
                case INVALID_MANIFEST -> new JobRegistry.JobError("INVALID_MANIFEST", "Stored manifest needs inspection");
                case INTEGRITY_FAILED -> new JobRegistry.JobError("HASH_MISMATCH", "Stored content needs inspection");
                case CANCELLED -> new JobRegistry.JobError("CANCELLED", "Previous download was cancelled");
                case FAILED -> health.state() == JobRegistry.State.FAILED
                        ? new JobRegistry.JobError("IO_ERROR", "Local data could not be checked")
                        : new JobRegistry.JobError("PREVIOUS_FAILURE", "Previous failure details were not retained");
                default -> new JobRegistry.JobError("RECOVERED_DOWNLOAD", "Waiting for explicit resume after restart");
            };
            Manifest manifest = health.manifest();
            Long size = manifest == null ? null : Long.valueOf(manifest.fileSize());
            Integer total = manifest == null ? null : Integer.valueOf(manifest.chunkCount());
            var snapshot = new JobRegistry.Snapshot(entry.jobId(), entry.fileId(), state,
                    entry.createdAt(), Instant.now(), state == JobRegistry.State.COMPLETE ? manifest : null,
                    error, size, health.verifiedBytes(), health.chunksDone(), total);
            jobs.add(new Restored(entry, snapshot));
        }
        return new Result(List.copyOf(jobs), loaded.ignoredFiles());
    }

    private static Health inspect(FileId id, ManifestStore manifests, ChunkStore chunks,
                                  FileCommitService commits) {
        Manifest manifest;
        try {
            manifest = manifests.get(id);
        } catch (NoSuchFileException exception) {
            return new Health(JobRegistry.State.WAITING_USER, null, 0, 0);
        } catch (IOException exception) {
            return new Health(exception instanceof FileSystemException ? JobRegistry.State.FAILED
                    : JobRegistry.State.INVALID_MANIFEST, null, 0, 0);
        }
        if (commits.isVerifiedComplete(id)) {
            return new Health(JobRegistry.State.COMPLETE, manifest, manifest.fileSize(), manifest.chunkCount());
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is required", exception);
        }
        long bytes = 0;
        int count = 0;
        boolean all = true;
        for (int index = 0; index < manifest.chunkCount(); index++) {
            try {
                byte[] chunk = chunks.readVerified(manifest, index);
                bytes += chunk.length;
                count++;
                digest.update(chunk);
            } catch (NoSuchFileException exception) {
                all = false;
            } catch (ChunkStore.CorruptChunkException exception) {
                return new Health(JobRegistry.State.INTEGRITY_FAILED, manifest, bytes, count);
            } catch (IOException exception) {
                return new Health(JobRegistry.State.FAILED, manifest, bytes, count);
            }
        }
        if (all && !HexFormat.of().formatHex(digest.digest()).equals(id.hex())) {
            return new Health(JobRegistry.State.INTEGRITY_FAILED, manifest, bytes, count);
        }
        return new Health(JobRegistry.State.WAITING_USER, manifest, bytes, count);
    }

    record Restored(DownloadJobStore.Entry entry, JobRegistry.Snapshot snapshot) { }
    record Result(List<Restored> jobs, List<String> ignoredFiles) { }
    private record Health(JobRegistry.State state, Manifest manifest, long verifiedBytes, int chunksDone) { }
}
