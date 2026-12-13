package io.github.invince.taskengine.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class HandlerRegistryTest {
    private TaskType<String, String> type(String id) {
        return TaskType.of(id, String.class, String.class, (in, ctx) -> in);
    }

    @Test
    void duplicateTypeIdRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> HandlerRegistry.of(type("a.b"), type("a.b")));
    }

    @Test
    void unknownTypeThrows() {
        var r = HandlerRegistry.of(type("a.b"));
        assertTrue(r.contains("a.b"));
        assertFalse(r.contains("nope"));
        assertThrows(IllegalArgumentException.class, () -> r.get("nope"));
    }

    @Test
    void fingerprintStableAcrossRegistrationOrder() {
        var r1 = HandlerRegistry.of(type("a.b"), type("c.d"));
        var r2 = HandlerRegistry.of(type("c.d"), type("a.b"));
        assertEquals(r1.fingerprint("application/cbor", 1), r2.fingerprint("application/cbor", 1));
    }

    @Test
    void fingerprintChangesWithSchemaCodecAndTypeSet() {
        var base = HandlerRegistry.of(type("a.b"));
        assertNotEquals(base.fingerprint("x", 1), base.fingerprint("x", 2));
        assertNotEquals(base.fingerprint("x", 1), base.fingerprint("y", 1));
        var more = HandlerRegistry.of(type("a.b"), type("c.d"));
        assertNotEquals(base.fingerprint("x", 1), more.fingerprint("x", 1));
    }
}
