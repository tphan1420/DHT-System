package kadshare.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.FileSystemException;

import static org.junit.jupiter.api.Assertions.*;

class StorageFullExceptionTest {
    @ParameterizedTest
    @ValueSource(strings = {"No space left on device", "Disk full", "There is not enough space on the disk",
            "Insufficient space", "Disk quota exceeded"})
    void translatesOsCapacityErrorsAndPreservesCause(String reason) {
        IOException original = new FileSystemException("temp", null, reason);
        IOException result = StorageFullException.translate(original);
        assertInstanceOf(StorageFullException.class, result);
        assertSame(original, result.getCause());
        assertSame(result, StorageFullException.translate(result));
    }

    @ParameterizedTest
    @ValueSource(strings = {"Access denied", "Read-only file system", "Not enough quota is available to process this command"})
    void unrelatedFilesystemFailuresAreNotMisreportedAsFullDisk(String reason) {
        IOException original = new FileSystemException("temp", null, reason);
        assertSame(original, StorageFullException.translate(original));
    }

    @Test
    void translatesPlainIoExceptionFromNativeWrite() {
        IOException original = new IOException("No space left on device");
        assertInstanceOf(StorageFullException.class, StorageFullException.translate(original));
    }

    @Test
    void missingReasonAndGenericIoFailureStayUnchanged() {
        IOException missing = new FileSystemException("temp");
        IOException generic = new IOException("disconnected");
        assertSame(missing, StorageFullException.translate(missing));
        assertSame(generic, StorageFullException.translate(generic));
    }
}
