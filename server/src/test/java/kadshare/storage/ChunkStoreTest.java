package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class ChunkStoreTest {
    @TempDir Path temp;

    private Manifest manifest(byte[] bytes) throws Exception {
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        return new Manifest(1, new FileId(hash), bytes.length, Manifest.CHUNK_SIZE,
                bytes.length == 0 ? List.of() : List.of(hash), "file.bin");
    }

    private void assertNoTempFiles() throws IOException {
        try (var files = Files.list(temp.resolve("data/tmp"))) {
            assertEquals(0, files.count());
        }
    }

    private Path official(Manifest m, int index) {
        return temp.resolve("data/files").resolve(m.fileId().hex()).resolve("chunks")
                .resolve(String.format(Locale.ROOT, "%08d.chunk", index));
    }

    @ParameterizedTest @ValueSource(ints={1,8191,8192,8193,262144})
    void storesVerifiedChunkAndReadsItBack(int size) throws Exception {
        byte[] bytes = new byte[size];
        new Random(17).nextBytes(bytes);
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        assertEquals(ChunkStore.PutResult.STORED, store.put(m, 0, new ByteArrayInputStream(bytes), size));
        assertArrayEquals(bytes, store.readVerified(m, 0));
        assertArrayEquals(bytes, Files.readAllBytes(official(m, 0)));
        assertNoTempFiles();
    }

    @Test void acceptsLastShortChunkFromRealBuilder() throws Exception {
        byte[] bytes = new byte[600000];
        new Random(42).nextBytes(bytes);
        var built = ManifestBuilder.build(Files.write(temp.resolve("source"), bytes), temp.resolve("prepared"));
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        for (int i=0; i<built.chunks().size(); i++) {
            try (InputStream in = Files.newInputStream(built.chunks().get(i))) {
                store.put(built.manifest(), i, in, built.manifest().expectedChunkSize(i));
            }
            byte[] expected = Arrays.copyOfRange(bytes, i*Manifest.CHUNK_SIZE,
                    Math.min(bytes.length, (i+1)*Manifest.CHUNK_SIZE));
            assertArrayEquals(expected, store.readVerified(built.manifest(), i));
        }
        assertNoTempFiles();
    }

    @Test void validatesDeclaredLengthBeforeReading() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        InputStream mustNotRead = new InputStream() {
            @Override public int read() { fail("Should reject before reading"); return -1; }
        };
        for (long length : new long[]{-1,0,2,4,Long.MAX_VALUE}) {
            assertThrows(IOException.class, () -> store.put(m, 0, mustNotRead, length));
        }
        assertFalse(Files.exists(official(m, 0)));
        assertNoTempFiles();
    }

    @Test void earlyEofAndWrongHashNeverPublish() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        assertThrows(IOException.class, () -> store.put(m, 0, new ByteArrayInputStream(new byte[]{1}), 3));
        assertThrows(IOException.class, () -> store.put(m, 0, new ByteArrayInputStream(new byte[]{3,2,1}), 3));
        assertFalse(Files.exists(official(m, 0)));
        assertNoTempFiles();
    }

    @Test void streamFailureIsCleanedUp() throws Exception {
        Manifest m = manifest(new byte[]{1,2,3});
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        InputStream broken = new InputStream() {
            private int calls;
            @Override public int read() throws IOException {
                if (calls++ == 0) return 1;
                throw new IOException("simulated interrupted input");
            }
        };
        assertThrows(IOException.class, () -> store.put(m, 0, broken, 3));
        assertFalse(Files.exists(official(m, 0)));
        assertNoTempFiles();
    }

    @Test void repeatedPutStillValidatesIncomingDataAndPreservesGoodCopy() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        store.put(m, 0, new ByteArrayInputStream(bytes), 3);
        assertEquals(ChunkStore.PutResult.ALREADY_PRESENT, store.put(m, 0, new ByteArrayInputStream(bytes), 3));
        assertThrows(IOException.class, () -> store.put(m, 0, new ByteArrayInputStream(new byte[]{9,9,9}), 3));
        assertArrayEquals(bytes, store.readVerified(m, 0));
        assertNoTempFiles();
    }

    @Test void consumesOnlyDeclaredBytesAndDoesNotCloseBorrowedInput() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        class Borrowed extends ByteArrayInputStream {
            boolean closed;
            Borrowed() { super(new byte[]{1,2,3,99}); }
            @Override public void close() { closed=true; }
        }
        Borrowed source = new Borrowed();
        store.put(m, 0, source, 3);
        assertFalse(source.closed);
        assertEquals(99, source.read());
    }

    @Test void rejectsInvalidIndexesAndEmptyFile() throws Exception {
        Manifest m = manifest(new byte[]{1});
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        assertThrows(IndexOutOfBoundsException.class, () -> store.put(m, -1, new ByteArrayInputStream(new byte[0]), 0));
        assertThrows(IndexOutOfBoundsException.class, () -> store.readVerified(m, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> store.put(manifest(new byte[0]), 0, new ByteArrayInputStream(new byte[0]), 0));
        assertNoTempFiles();
    }

    @Test void detectsMissingCorruptedAndOversizedOfficialChunk() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        assertThrows(IOException.class, () -> store.readVerified(m, 0));
        store.put(m, 0, new ByteArrayInputStream(bytes), 3);
        Files.write(official(m, 0), new byte[]{9,9,9});
        assertThrows(IOException.class, () -> store.readVerified(m, 0));
        assertThrows(IOException.class, () -> store.put(m, 0, new ByteArrayInputStream(bytes), 3));
        assertArrayEquals(new byte[]{9,9,9}, Files.readAllBytes(official(m, 0)));
        Files.write(official(m, 0), new byte[]{1,2,3,4});
        assertThrows(IOException.class, () -> store.readVerified(m, 0));
        assertNoTempFiles();
    }

    @Test void concurrentWritersPublishOneCompleteCopy() throws Exception {
        byte[] bytes = new byte[16384];
        new Random(1).nextBytes(bytes);
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<ChunkStore.PutResult>> tasks = new ArrayList<>();
            for (int i=0;i<16;i++) tasks.add(() -> store.put(m, 0, new ByteArrayInputStream(bytes), bytes.length));
            int stored=0;
            for (var future : executor.invokeAll(tasks)) {
                if (future.get()==ChunkStore.PutResult.STORED) stored++;
            }
            assertEquals(1, stored);
        }
        assertArrayEquals(bytes, store.readVerified(m, 0));
        assertNoTempFiles();
    }

    @Test void slowInputDoesNotHoldPublishLockOrExposePartialChunk() throws Exception {
        byte[] bytes = {1,2,3};
        Manifest m = manifest(bytes);
        ChunkStore store = new ChunkStore(temp.resolve("data"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        InputStream slow = new ByteArrayInputStream(bytes) {
            @Override public synchronized int read(byte[] b,int off,int len) {
                started.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("test timed out");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return super.read(b,off,len);
            }
        };
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> store.put(m, 0, slow, 3));
            try {
                assertTrue(started.await(2, TimeUnit.SECONDS));
                assertFalse(Files.exists(official(m, 0)));
                var second = executor.submit(() -> store.put(m, 0, new ByteArrayInputStream(bytes), 3));
                assertEquals(ChunkStore.PutResult.STORED, second.get(2, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
            assertEquals(ChunkStore.PutResult.ALREADY_PRESENT, first.get(2, TimeUnit.SECONDS));
        }
        assertNoTempFiles();
    }

    @ParameterizedTest
    @ValueSource(strings = {"en-US", "ar-EG"})
    @ResourceLock(Resources.LOCALE)
    void keepsChunkNamesStableWhenFormatLocaleChanges(String languageTag) throws Exception {
        Locale original = Locale.getDefault(Locale.Category.FORMAT);
        byte[] bytes = {1, 2, 3};
        Manifest m = manifest(bytes);
        Path data = temp.resolve("data");
        try {
            Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag(languageTag));
            ChunkStore store = new ChunkStore(data);
            assertEquals(ChunkStore.PutResult.STORED,
                    store.put(m, 0, new ByteArrayInputStream(bytes), bytes.length));
            Path chunks = data.resolve("files").resolve(m.fileId().hex()).resolve("chunks");
            assertTrue(Files.exists(chunks.resolve("00000000.chunk")));
            Locale.setDefault(Locale.Category.FORMAT,
                    languageTag.equals("en-US") ? Locale.forLanguageTag("ar-EG") : Locale.US);
            ChunkStore reopened = new ChunkStore(data);
            assertArrayEquals(bytes, reopened.readVerified(m, 0));
            assertEquals(ChunkStore.PutResult.ALREADY_PRESENT,
                    reopened.put(m, 0, new ByteArrayInputStream(bytes), bytes.length));
            try (var files = Files.list(chunks)) {
                assertEquals(1, files.count());
            }
            assertNoTempFiles();
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

}
