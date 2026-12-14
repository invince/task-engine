package io.github.invince.taskengine.task.local;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Test-only fault-injection hooks for the local adapter (docs/04 §1.2).
 * Production code must never arm these. Hooks are one-shot (except
 * {@link #pauseRenewal()}) and are consumed by {@link LocalTaskBackendOps}:
 * <ul>
 *   <li>{@link #crashAfterExecute()} — the next completion ack is suppressed,
 *       simulating a crash after the terminal plan landed but before ack.
 *       Arm it from inside a handler (just before returning/throwing) so the
 *       suppressed ack is that attempt's completion ack.</li>
 *   <li>{@link #dropNextAck()} — the next ack (any delivery) is suppressed.</li>
 *   <li>{@link #pauseRenewal()} — lease renewal becomes a no-op until
 *       {@link #resumeRenewal()}, simulating a paused/GC-stuck worker whose
 *       lease expires and whose delivery is reclaimed.</li>
 *   <li>{@link #failLedgerWriteOnce()} — the next {@code apply(plan)} fails
 *       with a version conflict before any mutation (atomic no-op), which
 *       the core ledger retry loop recomputes and reapplies.</li>
 * </ul>
 * State is static: tests must call {@link #reset()} in {@code @AfterEach}.
 */
public final class LocalFaults {
    private static final AtomicBoolean CRASH_AFTER_EXECUTE = new AtomicBoolean();
    private static final AtomicBoolean DROP_NEXT_ACK = new AtomicBoolean();
    private static final AtomicBoolean FAIL_LEDGER_WRITE_ONCE = new AtomicBoolean();
    private static final AtomicBoolean PAUSE_RENEWAL = new AtomicBoolean();

    private LocalFaults() {}

    public static void crashAfterExecute() { CRASH_AFTER_EXECUTE.set(true); }

    public static void dropNextAck() { DROP_NEXT_ACK.set(true); }

    public static void pauseRenewal() { PAUSE_RENEWAL.set(true); }

    public static void resumeRenewal() { PAUSE_RENEWAL.set(false); }

    public static void failLedgerWriteOnce() { FAIL_LEDGER_WRITE_ONCE.set(true); }

    public static void reset() {
        CRASH_AFTER_EXECUTE.set(false);
        DROP_NEXT_ACK.set(false);
        FAIL_LEDGER_WRITE_ONCE.set(false);
        PAUSE_RENEWAL.set(false);
    }

    static boolean consumeCrashAfterExecute() { return CRASH_AFTER_EXECUTE.getAndSet(false); }

    static boolean consumeDropNextAck() { return DROP_NEXT_ACK.getAndSet(false); }

    static boolean consumeFailLedgerWriteOnce() { return FAIL_LEDGER_WRITE_ONCE.getAndSet(false); }

    static boolean renewalPaused() { return PAUSE_RENEWAL.get(); }
}
