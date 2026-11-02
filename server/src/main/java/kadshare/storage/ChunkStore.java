package kadshare.storage;

import kadshare.model.Manifest;
import kadshare.util.HashUtils;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

public final class ChunkStore {
    public enum PutResult { STORED, ALREADY_PRESENT }

    private final Path filesDirectory;
    private final Path temporaryDirectory;
    private final ReentrantLock[] publishLocks = new ReentrantLock[64];

    public ChunkStore(Path dataDirectory) throws IOException {
        Path root = Objects.requireNonNull(dataDirectory, "dataDirectory")
                .toAbsolutePath().normalize();
        filesDirectory = root.resolve("files");
        temporaryDirectory = root.resolve("tmp");
        Files.createDirectories(temporaryDirectory);
        for (int i = 0; i < publishLocks.length; i++) {
            publishLocks[i] = new ReentrantLock();
        }
    }

    public PutResult put(Manifest manifest, int index, InputStream input,
                         long declaredLength) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        Objects.requireNonNull(input, "input");
        int expected = manifest.expectedChunkSize(index);
        if (declaredLength != expected) {
            throw new IOException("Độ dài khai báo không khớp chunk trong Manifest");
        }
        Path target = chunkPath(manifest, index);
        try {
            Path temporary = Files.createTempFile(temporaryDirectory, "chunk-", ".part");
            Throwable failure = null;
            try {
                try (OutputStream output = Files.newOutputStream(temporary)) {
                    copyExactly(input, output, expected);
                }
                if (!HashUtils.sha256(temporary).equals(manifest.chunkHashes().get(index))) {
                    throw new IncomingChunkMismatchException("SHA-256 chunk không khớp Manifest");
                }
                Files.createDirectories(target.getParent());
                boolean stored = publish(temporary, target);
                if (!stored) readVerified(manifest, index);
                return stored ? PutResult.STORED : PutResult.ALREADY_PRESENT;
            } catch (IOException | RuntimeException | Error e) {
                failure = e;
                throw e;
            } finally {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException cleanupError) {
                    if (failure != null) failure.addSuppressed(cleanupError);
                    else throw cleanupError;
                }
            }
        } catch (IOException exception) {
            throw StorageFullException.translate(exception);
        }
    }

    public byte[] readVerified(Manifest manifest, int index) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        int expected = manifest.expectedChunkSize(index);
        byte[] bytes;
        try (InputStream input = Files.newInputStream(chunkPath(manifest, index))) {
            bytes = input.readNBytes(expected + 1);
        }
        if (bytes.length != expected) {
            throw new CorruptChunkException("Kích thước chunk trên đĩa không đúng Manifest");
        }
        if (!sha256(bytes).equals(manifest.chunkHashes().get(index))) {
            throw new CorruptChunkException("SHA-256 chunk trên đĩa không khớp Manifest");
        }
        return bytes;
    }

    public static class CorruptChunkException extends IOException {
        private CorruptChunkException(String message) {
            super(message);
        }
    }

    public static final class IncomingChunkMismatchException extends CorruptChunkException {
        private IncomingChunkMismatchException(String message) {
            super(message);
        }
    }

    private Path chunkPath(Manifest manifest, int index) {
        return filesDirectory.resolve(manifest.fileId().hex()).resolve("chunks")
                .resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    private boolean publish(Path temporary, Path target) throws IOException {
        ReentrantLock lock = publishLocks[Math.floorMod(target.hashCode(), publishLocks.length)];
        lock.lock();
        try {
            if (Files.exists(target)) return false;
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
            return true;
        } finally {
            lock.unlock();
        }
    }

    private static void copyExactly(InputStream input, OutputStream output,
                                    int expected) throws IOException {
        byte[] buffer = new byte[Math.min(8192, expected)];
        int remaining = expected;
        while (remaining > 0) {
            int count = input.read(buffer, 0, Math.min(buffer.length, remaining));
            if (count == -1) throw new EOFException("Stream kết thúc khi chưa nhận đủ chunk");
            if (count == 0) {
                int single = input.read();
                if (single == -1) throw new EOFException("Stream kết thúc khi chưa nhận đủ chunk");
                output.write(single);
                remaining--;
            } else {
                output.write(buffer, 0, count);
                remaining -= count;
            }
        }
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK phải hỗ trợ SHA-256", e);
        }
    }
}
