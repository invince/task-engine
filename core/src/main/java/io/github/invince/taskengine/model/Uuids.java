package io.github.invince.taskengine.model;

import java.security.SecureRandom;
import java.util.UUID;

/** Minimal UUIDv7 generator (48-bit millisecond timestamp, version/variant marked). */
final class Uuids {
    private static final SecureRandom RANDOM = new SecureRandom();

    private Uuids() {}

    static UUID v7() {
        long ts = System.currentTimeMillis() & 0xFFFF_FFFF_FFFFL;
        long randA = RANDOM.nextLong() & 0x0FFFL;
        long msb = (ts << 16) | (0x7L << 12) | randA;
        long randB = RANDOM.nextLong();
        long lsb = (randB & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
        return new UUID(msb, lsb);
    }
}
