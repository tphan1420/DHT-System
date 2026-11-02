package kadshare.api;

import kadshare.model.FileId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class ApiJsonCodecTest {
    @ParameterizedTest
    @ValueSource(strings = {"{}", "[]", "null", "{\"fileId\":1}",
            "{\"fileId\":null}", "{\"fileId\":\"abc\"}", "{\"other\":\"abc\"}"})
    void rejectsWrongSchema(String json) {
        assertThrows(Exception.class, () -> ApiJsonCodec.downloadRequest(json.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void acceptsOneFileIdAndRejectsDuplicateExtraAndTrailingData() throws Exception {
        String field = "\"fileId\":\"" + FileId.EMPTY_SHA256 + "\"";
        assertEquals(new FileId(FileId.EMPTY_SHA256), ApiJsonCodec.downloadRequest(
                ("{" + field + "}").getBytes(StandardCharsets.UTF_8)));
        for (String json : new String[] {"{" + field + "," + field + "}",
                "{" + field + ",\"extra\":0}", "{" + field + "}{}"}) {
            assertThrows(Exception.class, () -> ApiJsonCodec.downloadRequest(json.getBytes(StandardCharsets.UTF_8)));
        }
        assertThrows(Exception.class, () -> ApiJsonCodec.downloadRequest(new byte[] {(byte) 0xc3, 0x28}));
    }
}
