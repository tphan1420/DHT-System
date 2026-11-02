package kadshare.storage;

import java.io.IOException;
import java.nio.file.FileSystemException;
import java.util.Locale;

/** Recognizes common OS disk-full errors without imposing an application storage quota. */
public final class StorageFullException extends IOException {
    private StorageFullException(IOException cause) {
        super("Storage device is full", cause);
    }

    public static boolean isStorageFull(IOException error) {
        return translate(error) instanceof StorageFullException;
    }

    static IOException translate(IOException error) {
        if (error instanceof StorageFullException) return error;
        String message = error instanceof FileSystemException filesystem
                ? filesystem.getReason() : error.getMessage();
        String reason = String.valueOf(message).toLowerCase(Locale.ROOT);
        if (reason.contains("no space left") || reason.contains("disk full")
                || reason.contains("not enough space") || reason.contains("insufficient space")
                || reason.contains("disk quota exceeded")) {
            return new StorageFullException(error);
        }
        return error;
    }
}
