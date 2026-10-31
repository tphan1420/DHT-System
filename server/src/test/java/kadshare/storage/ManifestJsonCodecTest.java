package kadshare.storage;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ManifestJsonCodecTest {
    @TempDir Path temp;
    private static final String HASH = "a".repeat(64);
    private static final FileId ID = new FileId(HASH);
    private static final Manifest SAMPLE = new Manifest(1, ID, 1, 262144, List.of(HASH), "report.pdf");

    private byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private String json() throws IOException {
        return new String(ManifestJsonCodec.encode(SAMPLE), StandardCharsets.UTF_8);
    }

    @Test void roundTripUsesExactlySixFields() throws IOException {
        byte[] encoded = ManifestJsonCodec.encode(SAMPLE);
        assertEquals(SAMPLE, ManifestJsonCodec.decode(encoded, ID));
        String json = new String(encoded, StandardCharsets.UTF_8);
        assertFalse(json.contains("chunkCount"));
        assertFalse(json.contains("expectedChunkSize"));
        assertFalse(json.startsWith("\uFEFF"));
        assertEquals(SAMPLE, ManifestJsonCodec.decode(bytes(json + " \r\n\t")));
    }

    @Test void acceptsDifferentFieldOrderAndWhitespace() throws IOException {
        String reordered = "{\"fileName\":\"report.pdf\",\"chunkHashes\":[\"" + HASH
                + "\"],\"chunkSize\":262144,\"fileSize\":1,\"fileId\":\"" + HASH
                + "\",\"version\":1}";
        assertEquals(SAMPLE, ManifestJsonCodec.decode(bytes(reordered)));
    }

    @Test void roundTripsEmptyAndMaximumChunkCountAndUnicodeEscapes() throws IOException {
        Manifest empty = new Manifest(1, new FileId(FileId.EMPTY_SHA256), 0, 262144, List.of(), "empty.txt");
        assertEquals(empty, ManifestJsonCodec.decode(ManifestJsonCodec.encode(empty)));
        Manifest maximum = new Manifest(1, ID, 1073741824L, 262144,
                Collections.nCopies(4096, HASH), "maximum.bin");
        byte[] encoded = ManifestJsonCodec.encode(maximum);
        assertTrue(encoded.length < Manifest.MAX_JSON_BYTES);
        assertEquals(maximum, ManifestJsonCodec.decode(encoded));
        Manifest unicode = new Manifest(1, ID, 1, 262144, List.of(HASH), "báo cáo \"v1\" 😀.pdf");
        assertEquals(unicode, ManifestJsonCodec.decode(ManifestJsonCodec.encode(unicode)));
    }

    @Test void rejectsDuplicateExtraMissingAndNullFields() throws IOException {
        String original = json();
        List<String> bad = List.of(
                original.replace("{", "{\"version\":1,"),
                original.replace("{", "{\"chunkCount\":1,"),
                original.replace("\"version\":1,", ""),
                original.replace("\"version\":1", "\"version\":null"),
                original.replace("\"fileName\":\"report.pdf\"", "\"fileName\":null"),
                original.replace("\"chunkHashes\":[\""+HASH+"\"]", "\"chunkHashes\":null"));
        for (String input : bad) assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(input)));
    }

    @ParameterizedTest
    @ValueSource(strings={"\"1\"", "1.0", "1e0", "true", "[]", "{}", "2147483648", "99999999999999999999999999"})
    void rejectsInvalidIntegerTypesAndRanges(String replacement) throws IOException {
        String input = json().replace("\"version\":1", "\"version\":" + replacement);
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(input)));
    }

    @Test void rejectsInvalidHashesCountsAndExpectedId() throws IOException {
        String original = json();
        List<String> bad = List.of(
                original.replace(HASH, "A".repeat(64)),
                original.replace("\"fileSize\":1", "\"fileSize\":-1"),
                original.replace("\"fileSize\":1", "\"fileSize\":9223372036854775808"),
                original.replace("\"chunkSize\":262144", "\"chunkSize\":4"),
                original.replace("[\""+HASH+"\"]", "[]"),
                original.replace("[\""+HASH+"\"]", "[null]"),
                original.replace("report.pdf", "folder/report.pdf"));
        for (String input : bad) assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(input)));
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(original), new FileId("b".repeat(64))));
    }

    @ParameterizedTest
    @ValueSource(strings={"", "{}", "[]", "null", "{", "{\"version\":", "{\"version\":1,}", "{version:1}", "{\"version\":/*x*/1}"})
    void rejectsMalformedOrIncompleteJson(String input) {
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(input)));
    }

    @Test void rejectsTrailingDocumentBomInvalidUtf8AndUnpairedSurrogate() throws IOException {
        String original = json();
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(original + "{}")));
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes("\uFEFF" + original)));
        byte[] corrupt = bytes(original);
        corrupt[0] = (byte) 0xFF;
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(corrupt));
        String badUnicode = original.replace("report.pdf", "\\uD800");
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(badUnicode)));
    }

    @Test void enforcesExactByteLimitOnMemoryAndDisk() throws IOException {
        byte[] encoded = ManifestJsonCodec.encode(SAMPLE);
        byte[] exact = Arrays.copyOf(encoded, Manifest.MAX_JSON_BYTES);
        Arrays.fill(exact, encoded.length, exact.length, (byte) ' ');
        assertEquals(SAMPLE, ManifestJsonCodec.decode(exact));
        byte[] tooLarge = Arrays.copyOf(exact, exact.length + 1);
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(tooLarge));
        Path path = Files.write(temp.resolve("large.json"), tooLarge);
        assertThrows(IOException.class, () -> ManifestJsonCodec.read(path));
    }

    @Test void boundsStringsNamesDepthAndArrayCount() throws IOException {
        String original = json();
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(original.replace("report.pdf", "x".repeat(2000)))));
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes("{\""+"x".repeat(2000)+"\":1}")));
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(original.replace("[\""+HASH+"\"]", "[[[[]]]]"))));
        String array = "[" + String.join(",", Collections.nCopies(4097, "\""+HASH+"\"")) + "]";
        assertThrows(IOException.class, () -> ManifestJsonCodec.decode(bytes(original.replace("[\""+HASH+"\"]", array))));
    }

    @Test void builderDiskRoundTripAndNoOverwrite() throws IOException {
        Path source = Files.writeString(temp.resolve("source.txt"), "actual file bytes");
        var prepared = ManifestBuilder.build(source, temp.resolve("chunks"));
        Path path = temp.resolve("manifest.json");
        ManifestJsonCodec.writeNew(path, prepared.manifest());
        assertEquals(prepared.manifest(), ManifestJsonCodec.read(path));
        byte[] saved = Files.readAllBytes(path);
        assertThrows(IOException.class, () -> ManifestJsonCodec.writeNew(path, SAMPLE));
        assertArrayEquals(saved, Files.readAllBytes(path));
        assertThrows(IOException.class, () -> ManifestJsonCodec.read(temp.resolve("missing")));
        assertThrows(IOException.class, () -> ManifestJsonCodec.writeNew(temp.resolve("absent/manifest.json"), SAMPLE));
    }
}
