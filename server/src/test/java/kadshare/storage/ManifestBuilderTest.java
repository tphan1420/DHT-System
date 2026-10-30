package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import static org.junit.jupiter.api.Assertions.*;

class ManifestBuilderTest {
    @TempDir Path temp;

    @ParameterizedTest
    @ValueSource(ints={0,1,8191,8192,8193,262143,262144,262145,524288,600000})
    void buildsMetadataForActualBytesAndRoundTrips(int size) throws IOException {
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        Path source = Files.write(temp.resolve("report.bin"), bytes);
        ManifestBuilder.BuildResult result = ManifestBuilder.build(source, temp.resolve("chunks"));
        Manifest m = result.manifest();
        assertEquals(1, m.version());
        assertEquals("report.bin", m.fileName());
        assertEquals(size, m.fileSize());
        assertEquals(262144, m.chunkSize());
        assertEquals((size + 262143) / 262144, m.chunkCount());
        assertEquals(new FileId(HashUtils.sha256(source)), m.fileId());
        assertEquals(m.chunkCount(), result.chunks().size());
        for (int i=0; i<m.chunkCount(); i++) {
            assertEquals(m.expectedChunkSize(i), Files.size(result.chunks().get(i)));
            assertEquals(m.chunkHashes().get(i), HashUtils.sha256(result.chunks().get(i)));
        }
        if (size==0) assertEquals(FileId.EMPTY_SHA256, m.fileId().hex());
        Path restored = temp.resolve("restored.bin");
        FileChunker.merge(result.chunks(), restored);
        assertArrayEquals(bytes, Files.readAllBytes(restored));
        assertThrows(UnsupportedOperationException.class, () -> result.chunks().clear());
        assertArrayEquals(bytes, Files.readAllBytes(source));
    }

    @Test void contentIdIsIndependentOfFileName() throws IOException {
        Path first = Files.writeString(temp.resolve("first.txt"), "abc");
        Path second = Files.writeString(temp.resolve("second.txt"), "abc");
        Manifest a = ManifestBuilder.build(first, temp.resolve("a")).manifest();
        Manifest b = ManifestBuilder.build(second, temp.resolve("b")).manifest();
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", a.fileId().hex());
        assertNotEquals(a.fileName(), b.fileName());
        assertTrue(a.sameContentMetadata(b));
    }

    @Test void changedContentChangesId() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "abc");
        Manifest before = ManifestBuilder.build(source, temp.resolve("a")).manifest();
        Files.writeString(source, "abd");
        Manifest after = ManifestBuilder.build(source, temp.resolve("b")).manifest();
        assertNotEquals(before.fileId(), after.fileId());
        assertNotEquals(before.chunkHashes(), after.chunkHashes());
    }

    @Test void existingDirectoryAndSourceRemainUntouched() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "abc");
        Path directory = Files.createDirectory(temp.resolve("chunks"));
        Path sentinel = Files.writeString(directory.resolve("keep"), "keep");
        assertThrows(IOException.class, () -> ManifestBuilder.build(source, directory));
        assertEquals("keep", Files.readString(sentinel));
        assertEquals("abc", Files.readString(source));
        assertThrows(IOException.class, () -> ManifestBuilder.build(source, source));
        assertEquals("abc", Files.readString(source));
    }

    @Test void rejectsMissingSourceDirectorySourceAndMissingParent() throws IOException {
        Path destination = temp.resolve("chunks");
        assertThrows(IOException.class, () -> ManifestBuilder.build(temp.resolve("missing"), destination));
        assertThrows(IOException.class, () -> ManifestBuilder.build(temp, destination));
        assertFalse(Files.exists(destination));
        Path source = Files.writeString(temp.resolve("source"), "abc");
        assertThrows(IOException.class, () -> ManifestBuilder.build(source, temp.resolve("absent/chunks")));
    }

    @Test void nullArgumentsFailBeforeWriting() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "abc");
        assertThrows(NullPointerException.class, () -> ManifestBuilder.build(null, temp.resolve("chunks")));
        assertThrows(NullPointerException.class, () -> ManifestBuilder.build(source, null));
        assertFalse(Files.exists(temp.resolve("chunks")));
    }
}
