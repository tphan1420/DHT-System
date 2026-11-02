package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

public final class ManifestStore {
    public enum PutResult { STORED, ALREADY_PRESENT, CONFLICT }

    private final Path filesDirectory;
    private final Path temporaryDirectory;
    private final ReentrantLock[] publishLocks = new ReentrantLock[64];

    public ManifestStore(Path dataDirectory) throws IOException {
        Path root = Objects.requireNonNull(dataDirectory, "dataDirectory")
                .toAbsolutePath().normalize();
        filesDirectory = root.resolve("files");
        temporaryDirectory = root.resolve("tmp");
        Files.createDirectories(temporaryDirectory);
        for (int index = 0; index < publishLocks.length; index++) {
            publishLocks[index] = new ReentrantLock();
        }
    }

    public PutResult put(Manifest manifest) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        byte[] bytes = ManifestJsonCodec.encode(manifest);
        Path target = manifestPath(manifest.fileId());
        try {
            Path temporary = Files.createTempFile(temporaryDirectory, "manifest-", ".part");
            Throwable failure = null;
            try {
                Files.write(temporary, bytes);
                Files.createDirectories(target.getParent());
                if (publish(temporary, target)) {
                    return PutResult.STORED;
                }
                Manifest existing = get(manifest.fileId());
                return existing.sameContentMetadata(manifest)
                        ? PutResult.ALREADY_PRESENT : PutResult.CONFLICT;
            } catch (IOException | RuntimeException | Error exception) {
                failure = exception;
                throw exception;
            } finally {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException cleanupError) {
                    if (failure != null) {
                        failure.addSuppressed(cleanupError);
                    } else {
                        throw cleanupError;
                    }
                }
            }
        } catch (IOException exception) {
            throw StorageFullException.translate(exception);
        }
    }

    public Manifest get(FileId fileId) throws IOException {
        Objects.requireNonNull(fileId, "fileId");
        Manifest manifest = ManifestJsonCodec.read(manifestPath(fileId));
        if (!fileId.equals(manifest.fileId())) {
            throw new IOException("FileId trong Manifest không khớp thư mục lưu");
        }
        return manifest;
    }

    private Path manifestPath(FileId fileId) {
        return filesDirectory.resolve(fileId.hex()).resolve("manifest.json");
    }

    private boolean publish(Path temporary, Path target) throws IOException {
        ReentrantLock lock = publishLocks[Math.floorMod(target.hashCode(), publishLocks.length)];
        lock.lock();
        try {
            if (Files.exists(target)) {
                return false;
            }
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
            return true;
        } finally {
            lock.unlock();
        }
    }
}
