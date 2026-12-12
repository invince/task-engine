package io.github.invince.taskengine.codec.jackson;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class JacksonCodecTest {
    record Req(String orderId, int qty, List<String> tags) {}

    @Test
    void jsonRoundTripsRecord() {
        var codec = JacksonCodec.json();
        Req in = new Req("O-1", 3, List.of("a", "b"));
        Req out = codec.decode(codec.encode(in, Req.class), Req.class);
        assertEquals(in, out);
        assertEquals("application/json", codec.contentType());
    }

    @Test
    void cborRoundTripsRecord() {
        var codec = JacksonCodec.cbor();
        Req in = new Req("O-2", 1, List.of());
        byte[] bytes = codec.encode(in, Req.class);
        Req out = codec.decode(bytes, Req.class);
        assertEquals(in, out);
        assertEquals("application/cbor", codec.contentType());
        // CBOR map header for a 3-field record is not printable JSON text
        assertFalse(new String(bytes, java.nio.charset.StandardCharsets.UTF_8).startsWith("{"));
    }

    @Test
    void decodeBadBytesFails() {
        var codec = JacksonCodec.cbor();
        assertThrows(RuntimeException.class, () -> codec.decode(new byte[]{0x00, 0x01}, Req.class));
    }
}
