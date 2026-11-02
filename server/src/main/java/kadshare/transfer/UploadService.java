package kadshare.transfer;

import kadshare.model.Manifest;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestStore;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/** Imports a private staged file; publication is deliberately a separate step after commit. */
public final class UploadService {
    private final ManifestStore manifests;
    private final ChunkStore chunks;
    private final FileCommitService commits;

    public UploadService(ManifestStore manifests, ChunkStore chunks, FileCommitService commits) {
        this.manifests = manifests;
        this.chunks = chunks;
        this.commits = commits;
    }

    public Manifest store(Path source, String fileName, Path chunkDirectory) throws IOException {
        ManifestBuilder.BuildResult built = ManifestBuilder.build(source, chunkDirectory);
        Manifest original = built.manifest();
        Manifest manifest = new Manifest(original.version(), original.fileId(), original.fileSize(),
                original.chunkSize(), original.chunkHashes(), fileName);
        if (manifests.put(manifest) == ManifestStore.PutResult.CONFLICT) {
            throw new IOException("Conflicting manifest for file ID");
        }
        for (int index = 0; index < manifest.chunkCount(); index++) {
            if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Upload stopped");
            try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                chunks.put(manifest, index, input, manifest.expectedChunkSize(index));
            }
        }
        // A repeated upload can reuse the already verified immutable content.
        if (!commits.isVerifiedComplete(manifest.fileId())) commits.commit(manifest.fileId());
        return manifests.get(manifest.fileId());
    }
}
