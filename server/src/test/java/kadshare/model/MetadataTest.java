package kadshare.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class MetadataTest {
    private static final String HASH = "a".repeat(64);
    private static final FileId ID = new FileId(HASH);

    private Manifest manifest(long size, List<String> hashes, String name) {
        return new Manifest(1, size == 0 ? new FileId(FileId.EMPTY_SHA256) : ID,
                size, Manifest.CHUNK_SIZE, hashes, name);
    }

    @Test void fileIdBinaryRoundTripAndValueEquality() {
        assertEquals(ID, FileId.fromBytes(ID.toBytes()));
        assertEquals(ID.hashCode(), new FileId(HASH).hashCode());
        assertEquals(HASH, ID.toString());
        byte[] bytes = ID.toBytes();
        bytes[0] = 0;
        assertEquals(HASH, ID.hex());
        FileId saved = FileId.fromBytes(bytes);
        bytes[0] = 1;
        assertNotEquals(saved, FileId.fromBytes(bytes));
    }

    @ParameterizedTest @ValueSource(strings={"", "abc", "AA", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "gggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggg"})
    void rejectsMalformedFileId(String value) {
        assertThrows(IllegalArgumentException.class, () -> new FileId(value));
    }

    @Test void rejectsWrongBinaryLengthAndNulls() {
        assertThrows(IllegalArgumentException.class, () -> FileId.fromBytes(new byte[31]));
        assertThrows(IllegalArgumentException.class, () -> FileId.fromBytes(new byte[33]));
        assertThrows(NullPointerException.class, () -> new FileId(null));
        assertThrows(NullPointerException.class, () -> FileId.fromBytes(null));
        assertThrows(NullPointerException.class, () -> new Manifest(1, null, 0, Manifest.CHUNK_SIZE, List.of(), "x"));
        assertThrows(NullPointerException.class, () -> manifest(1, null, "x"));
        assertThrows(NullPointerException.class, () -> manifest(1, List.of(HASH), null));
    }

    @Test void emptyFileHasNoChunk() {
        Manifest empty = manifest(0, List.of(), "empty.txt");
        assertEquals(0, empty.chunkCount());
        assertThrows(IndexOutOfBoundsException.class, () -> empty.expectedChunkSize(0));
        assertThrows(IllegalArgumentException.class, () -> new Manifest(1, ID, 0, Manifest.CHUNK_SIZE, List.of(), "empty.txt"));
    }

    @Test void calculatesLastChunkAndRejectsInvalidIndex() {
        Manifest m = manifest(600000, List.of(HASH, HASH, HASH), "report.pdf");
        assertEquals(3, m.chunkCount());
        assertEquals(262144, m.expectedChunkSize(0));
        assertEquals(262144, m.expectedChunkSize(1));
        assertEquals(75712, m.expectedChunkSize(2));
        assertThrows(IndexOutOfBoundsException.class, () -> m.expectedChunkSize(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> m.expectedChunkSize(3));
    }

    @Test void handlesOneByteExactMultipleAndMaximumSize() {
        assertEquals(1, manifest(1, List.of(HASH), "one").expectedChunkSize(0));
        Manifest exact = manifest(524288, List.of(HASH, HASH), "exact");
        assertEquals(2, exact.chunkCount());
        assertEquals(262144, exact.expectedChunkSize(1));
        Manifest maximum = manifest(1073741824L, java.util.Collections.nCopies(4096, HASH), "max");
        assertEquals(4096, maximum.chunkCount());
        assertEquals(262144, maximum.expectedChunkSize(4095));
    }

    @Test void rejectsInvalidSizesVersionsAndHashLists() {
        assertThrows(IllegalArgumentException.class, () -> manifest(-1, List.of(), "x"));
        assertThrows(IllegalArgumentException.class, () -> manifest(1073741825L, List.of(), "x"));
        assertThrows(IllegalArgumentException.class, () -> new Manifest(2, ID, 1, Manifest.CHUNK_SIZE, List.of(HASH), "x"));
        assertThrows(IllegalArgumentException.class, () -> new Manifest(1, ID, 1, 1024, List.of(HASH), "x"));
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of(), "x"));
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of("F".repeat(64)), "x"));
        assertThrows(NullPointerException.class, () -> manifest(1, java.util.Arrays.asList((String) null), "x"));
    }

    @ParameterizedTest @ValueSource(strings={"", ".", "..", "a/b", "a\\b", "a\n", "a\u0000"})
    void rejectsUnsafeNames(String name) {
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of(HASH), name));
    }

    @Test void fileNameLimitUsesUtf8BytesAndRejectsBrokenUnicode() {
        assertDoesNotThrow(() -> manifest(1, List.of(HASH), "a".repeat(255)));
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of(HASH), "a".repeat(256)));
        assertDoesNotThrow(() -> manifest(1, List.of(HASH), "é".repeat(127)));
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of(HASH), "é".repeat(128)));
        assertThrows(IllegalArgumentException.class, () -> manifest(1, List.of(HASH), String.valueOf((char) 0xD800)));
    }

    @Test void defensiveCopyAndTechnicalComparisonIgnoringName() {
        List<String> hashes = new ArrayList<>(List.of(HASH));
        Manifest m = manifest(1, hashes, "first.txt");
        hashes.set(0, "b".repeat(64));
        assertEquals(HASH, m.chunkHashes().get(0));
        assertThrows(UnsupportedOperationException.class, () -> m.chunkHashes().add(HASH));
        Manifest renamed = manifest(1, List.of(HASH), "second.txt");
        assertNotEquals(m, renamed);
        assertTrue(m.sameContentMetadata(renamed));
        assertFalse(m.sameContentMetadata(manifest(1, List.of("b".repeat(64)), "first.txt")));
        assertFalse(m.sameContentMetadata(null));
    }
}
