package kadshare.storage;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonToken;
import kadshare.model.FileId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class FileStateStoreTest {
    @TempDir Path temporary;
    private final FileId id = new FileId("a".repeat(64));

    private Map<String, Object> readSnapshot(FileId fileId) throws IOException {
        Path path = temporary.resolve("files").resolve(fileId.hex()).resolve("state.json");
        Map<String, Object> fields = new HashMap<>();
        try (var input = Files.newInputStream(path);
             var parser = new JsonFactory().createParser(input)) {
            assertEquals(JsonToken.START_OBJECT, parser.nextToken());
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                assertEquals(JsonToken.FIELD_NAME, parser.currentToken());
                String name = parser.currentName();
                parser.nextToken();
                Object value = parser.currentToken() == JsonToken.VALUE_NUMBER_INT
                        ? parser.getIntValue() : parser.getText();
                assertNull(fields.put(name, value));
            }
            assertNull(parser.nextToken());
        }
        return fields;
    }

    private void assertNoTemporaryFiles() throws IOException {
        try (var files = Files.list(temporary.resolve("tmp"))) {
            assertEquals(0, files.count());
        }
    }

    @ParameterizedTest
    @EnumSource(FileStateStore.State.class)
    void writesCompleteJsonHintForEachState(FileStateStore.State state) throws Exception {
        FileStateStore store = new FileStateStore(temporary);
        store.write(id, state);
        assertEquals(Map.of("version", 1, "fileId", id.hex(), "state", state.name()),
                readSnapshot(id));
        assertNoTemporaryFiles();
    }

    @Test
    void replacesExistingSnapshotAndAllowsRepeatedWrites() throws Exception {
        FileStateStore store = new FileStateStore(temporary);
        store.write(id, FileStateStore.State.INCOMPLETE);
        store.write(id, FileStateStore.State.VERIFIED_COMPLETE);
        assertEquals("VERIFIED_COMPLETE", readSnapshot(id).get("state"));
        store.write(id, FileStateStore.State.INCOMPLETE);
        store.write(id, FileStateStore.State.INCOMPLETE);
        assertEquals("INCOMPLETE", readSnapshot(id).get("state"));
        assertNoTemporaryFiles();
    }

    @Test
    void failedPublicationCleansTemporaryFileAndPreservesBlocker() throws Exception {
        FileStateStore store = new FileStateStore(temporary);
        Path blocker = Files.writeString(temporary.resolve("files"), "keep");
        assertThrows(IOException.class,
                () -> store.write(id, FileStateStore.State.VERIFIED_COMPLETE));
        assertEquals("keep", Files.readString(blocker));
        assertNoTemporaryFiles();
    }

    @Test
    void differentFileIdsHaveIndependentSnapshots() throws Exception {
        FileStateStore store = new FileStateStore(temporary);
        FileId second = new FileId("b".repeat(64));
        store.write(id, FileStateStore.State.INCOMPLETE);
        store.write(second, FileStateStore.State.VERIFIED_COMPLETE);
        assertEquals("INCOMPLETE", readSnapshot(id).get("state"));
        assertEquals("VERIFIED_COMPLETE", readSnapshot(second).get("state"));
        assertNoTemporaryFiles();
    }
}
