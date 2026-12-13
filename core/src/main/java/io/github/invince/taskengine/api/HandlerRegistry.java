package io.github.invince.taskengine.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Immutable typeId -> TaskType registry built at assembly time. */
public final class HandlerRegistry {
    private final Map<String, TaskType<?, ?>> byId;

    private HandlerRegistry(Map<String, TaskType<?, ?>> byId) { this.byId = Map.copyOf(byId); }

    /** Registry containing exactly the given types (duplicate type ids fail). */
    public static HandlerRegistry of(TaskType<?, ?>... types) {
        Builder b = builder();
        for (TaskType<?, ?> t : types) b.register(t);
        return b.build();
    }

    /** Create an empty registry builder. */
    public static Builder builder() { return new Builder(); }

    /** Look up a type by id; throws when unknown. */
    public TaskType<?, ?> get(String typeId) {
        TaskType<?, ?> t = byId.get(typeId);
        if (t == null) throw new IllegalArgumentException("unknown typeId: " + typeId);
        return t;
    }

    /** Whether a type id is registered. */
    public boolean contains(String typeId) { return byId.containsKey(typeId); }

    /** Registered type ids, sorted. */
    public List<String> typeIds() {
        List<String> ids = new ArrayList<>(byId.keySet());
        ids.sort(String::compareTo);
        return ids;
    }

    /**
     * Contract fingerprint: registry version (sorted typeIds + codec content type)
     * combined with the queue schema version. Handler logic changes alone do not
     * change it.
     */
    public String fingerprint(String codecContentType, int schemaVersion) {
        String material = String.join(",", typeIds()) + '|' + codecContentType + '|' + schemaVersion;
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(material.getBytes(StandardCharsets.UTF_8));
            return "v" + schemaVersion + ":" + HexFormat.of().formatHex(digest).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static final class Builder {
        private final Map<String, TaskType<?, ?>> map = new HashMap<>();

        /** Register one type (duplicate type ids fail at build). */
        public Builder register(TaskType<?, ?> type) {
            Objects.requireNonNull(type, "type");
            TaskType<?, ?> prev = map.putIfAbsent(type.id(), type);
            if (prev != null) throw new IllegalArgumentException("duplicate typeId: " + type.id());
            return this;
        }

        /** Build the immutable registry. */
        public HandlerRegistry build() { return new HandlerRegistry(map); }
    }
}
