package kadshare.storage;

import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import static org.junit.jupiter.api.Assertions.*;

class FileStorageTest {
    @TempDir Path temp;

    @Test void knownSha256Vectors() throws IOException {
        Path file = temp.resolve("hash");
        Files.write(file, new byte[0]);
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", HashUtils.sha256(file));
        Files.writeString(file, "abc");
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", HashUtils.sha256(file));
    }

    @ParameterizedTest @ValueSource(ints={0,1,1023,1024,1025,32775})
    void binaryRoundTrip(int length) throws IOException {
        byte[] data = new byte[length];
        new Random(42).nextBytes(data);
        Path source = Files.write(temp.resolve("source"), data);
        List<Path> chunks = FileChunker.split(source, temp.resolve("chunks"), 1024);
        assertEquals((length + 1023) / 1024, chunks.size());
        for (int i=0; i<chunks.size(); i++) {
            assertEquals(Math.min(1024, length-i*1024), Files.size(chunks.get(i)));
        }
        Path result = temp.resolve("result");
        FileChunker.merge(chunks, result);
        assertArrayEquals(data, Files.readAllBytes(result));
        assertEquals(HashUtils.sha256(source), HashUtils.sha256(result));
    }

    @Test void chunkSizeOne() throws IOException {
        Path source = Files.write(temp.resolve("source"), new byte[]{0,-1,10});
        List<Path> chunks = FileChunker.split(source, temp.resolve("chunks"), 1);
        assertEquals(3, chunks.size());
        Path result = temp.resolve("result");
        FileChunker.merge(chunks, result);
        assertEquals(-1, Files.mismatch(source, result));
    }

    @Test void rejectsInvalidSizeWithoutCreatingDirectory() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "abc");
        for (int size : new int[]{0,-1}) {
            assertThrows(IllegalArgumentException.class, () -> FileChunker.split(source, temp.resolve("chunks"), size));
        }
        assertFalse(Files.exists(temp.resolve("chunks")));
    }

    @Test void neverOverwritesExistingOutput() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "keep");
        Path directory = Files.createDirectory(temp.resolve("chunks"));
        assertThrows(IOException.class, () -> FileChunker.split(source, directory, 2));
        assertThrows(IOException.class, () -> FileChunker.merge(List.of(source), source));
        assertEquals("keep", Files.readString(source));
    }

    @Test void missingChunkCleansPartialMerge() throws IOException {
        Path first = Files.writeString(temp.resolve("first"), "abc");
        Path result = temp.resolve("result");
        assertThrows(IOException.class, () -> FileChunker.merge(List.of(first, temp.resolve("missing")), result));
        assertFalse(Files.exists(result));
        assertEquals("abc", Files.readString(first));
    }

    @Test void hashDetectsCorruptionAndWrongOrder() throws IOException {
        Path source = Files.writeString(temp.resolve("source"), "abcdefghij");
        List<Path> chunks = FileChunker.split(source, temp.resolve("chunks"), 4);
        List<Path> reversed = new ArrayList<>(chunks);
        Collections.reverse(reversed);
        Path wrong = temp.resolve("wrong");
        FileChunker.merge(reversed, wrong);
        assertNotEquals(HashUtils.sha256(source), HashUtils.sha256(wrong));
        Files.writeString(chunks.get(0), "xxxx");
        Path corrupt = temp.resolve("corrupt");
        FileChunker.merge(chunks, corrupt);
        assertNotEquals(HashUtils.sha256(source), HashUtils.sha256(corrupt));
    }

    @Test void missingSourceDoesNotCreateOutputDirectory() {
        assertThrows(IOException.class, () -> FileChunker.split(temp.resolve("missing"), temp.resolve("chunks"), 4));
        assertThrows(IOException.class, () -> HashUtils.sha256(temp.resolve("missing")));
        assertFalse(Files.exists(temp.resolve("chunks")));
    }
}
