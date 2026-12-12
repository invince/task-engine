package io.github.invince.taskengine.codec.jackson;

import io.github.invince.taskengine.spi.Codec;
import java.util.Objects;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.dataformat.cbor.CBORMapper;
import tools.jackson.dataformat.cbor.CBORFactory;
import tools.jackson.core.json.JsonFactory;

/**
 * Codec backed by Jackson 3. Types are always explicit (from the registry);
 * default typing is never enabled, so payload data cannot smuggle class names.
 */
public final class JacksonCodec implements Codec {

    public enum Format {
        JSON("application/json"),
        CBOR("application/cbor");

        private final String contentType;
        Format(String contentType) { this.contentType = contentType; }
        public String contentType() { return contentType; }
    }

    private final ObjectMapper mapper;
    private final Format format;

    public JacksonCodec(ObjectMapper mapper, Format format) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.format = Objects.requireNonNull(format, "format");
    }

    public static JacksonCodec json() {
        return new JacksonCodec(JsonMapper.builder().build(), Format.JSON);
    }

    public static JacksonCodec cbor() {
        return new JacksonCodec(CBORMapper.builder(CBORFactory.builder().build()).build(), Format.CBOR);
    }

    public static JacksonCodec of(Format format) {
        return format == Format.JSON ? json() : cbor();
    }

    @Override public String contentType() { return format.contentType(); }

    @Override
    public <T> byte[] encode(T value, Class<T> type) {
        Objects.requireNonNull(type, "type");
        try {
            JavaType javaType = mapper.constructType(type);
            return mapper.writerFor(javaType).writeValueAsBytes(value);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("encode failed for " + type.getName(), e);
        }
    }

    @Override
    public <T> T decode(byte[] bytes, Class<T> type) {
        Objects.requireNonNull(bytes, "bytes");
        Objects.requireNonNull(type, "type");
        try {
            return mapper.readValue(bytes, type);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("decode failed for " + type.getName(), e);
        }
    }
}
