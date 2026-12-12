package io.github.invince.taskengine.spi;

/** Payload/result encoding. Types come from the handler registry, never from wire data. */
public interface Codec {
    String contentType();

    <T> byte[] encode(T value, Class<T> type);

    <T> T decode(byte[] bytes, Class<T> type);
}
