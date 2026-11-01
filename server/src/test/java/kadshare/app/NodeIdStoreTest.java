package kadshare.app;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import kadshare.model.NodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class NodeIdStoreTest {
    @TempDir Path directory;

    @Test
    void createsMissingDirectoryAndReusesIdentityWithoutRewritingFile() throws Exception {
        Path data = directory.resolve("node/data");
        NodeId first = NodeIdStore.loadOrCreate(data);
        Path file = data.resolve("node-id.hex");
        assertEquals(first.toHex() + "\n", Files.readString(file));
        var modified = Files.getLastModifiedTime(file);
        assertEquals(first, NodeIdStore.loadOrCreate(data));
        assertEquals(modified, Files.getLastModifiedTime(file));
    }

    @Test
    void separateDirectoriesHaveTheirOwnPersistentIdentity() throws Exception {
        NodeId first = NodeIdStore.loadOrCreate(directory.resolve("first"));
        NodeId second = NodeIdStore.loadOrCreate(directory.resolve("second"));
        assertNotEquals(first, second);
        assertEquals(first, NodeIdStore.loadOrCreate(directory.resolve("first")));
        assertEquals(second, NodeIdStore.loadOrCreate(directory.resolve("second")));
    }

    @Test
    void readsExistingIdentityWithNoNewlineLfOrCrLf() throws Exception {
        NodeId expected = NodeId.random();
        Path file = directory.resolve("node-id.hex");
        for (String ending : new String[] {"", "\n", "\r\n"}) {
            String original = expected.toHex() + ending;
            Files.writeString(file, original);
            assertEquals(expected, NodeIdStore.loadOrCreate(directory));
            assertEquals(original, Files.readString(file));
        }
    }

    @Test
    void rejectsMalformedIdentityWithoutReplacingIt() throws Exception {
        Path file = directory.resolve("node-id.hex");
        for (String invalid : new String[] {"", "0".repeat(63), "0".repeat(65),
                "g".repeat(64), "A".repeat(64), "0".repeat(64) + "\n\n", "0".repeat(100_000)}) {
            byte[] original = invalid.getBytes(StandardCharsets.US_ASCII);
            Files.write(file, original);
            assertThrows(IOException.class, () -> NodeIdStore.loadOrCreate(directory));
            assertArrayEquals(original, Files.readAllBytes(file));
        }
    }

    @Test
    void invalidDataDirectoryFailsRatherThanCreatingAnEphemeralIdentity() throws Exception {
        Path notDirectory = directory.resolve("blocked");
        Files.writeString(notDirectory, "existing data");
        assertThrows(IOException.class, () -> NodeIdStore.loadOrCreate(notDirectory));
        assertEquals("existing data", Files.readString(notDirectory));
    }

    @Test
    void identityPathBeingDirectoryIsAnErrorAndIsNotReplaced() throws Exception {
        Path blocked = Files.createDirectory(directory.resolve("node-id.hex"));
        assertThrows(IOException.class, () -> NodeIdStore.loadOrCreate(directory));
        assertTrue(Files.isDirectory(blocked));
    }
}
