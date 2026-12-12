package io.github.invince.taskengine.task.local;

import io.github.invince.taskengine.spi.Codec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Direct-object codec for the local backend: payloads travel by reference.
 * encode/decode exist only for size estimation compatibility; the local
 * path itself never serializes (see EngineImpl.isDirectPayload).
 */
public final class LocalCodec implements Codec {
    @Override public String contentType() { return "local-direct"; }

    @Override
    public <T> byte[] encode(T value, Class<T> type) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            try (ObjectOutputStream oos = new ObjectOutputStream(baos)) { oos.writeObject(value); }
            return baos.toByteArray();
        } catch (Exception e) {
            return new byte[1]; // non-serializable payload: size unknown, let it pass locally
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> T decode(byte[] bytes, Class<T> type) {
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return (T) ois.readObject();
        } catch (Exception e) {
            throw new IllegalStateException("local decode failed", e);
        }
    }
}
