package io.github.invince.taskengine.model;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.api.Priority;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ModelValuesTest {
    private Envelope env(int attempt) {
        return new Envelope(TaskId.of("t1"), ForkId.of("f1"), "a.b", 3, attempt, "in",
                RetryPolicy.none(), "k1", Priority.HIGH, Instant.parse("2030-01-01T00:00:00Z"),
                Map.of("x", "y"), Instant.parse("2029-01-01T00:00:00Z"), "tp-1", null);
    }

    @Test void idsRequireValueAndRandomAreUuidv7() {
        assertThrows(NullPointerException.class, () -> TaskId.of(null));
        assertThrows(NullPointerException.class, () -> ForkId.of(null));
        var a = TaskId.random(); var b = ForkId.random();
        assertEquals(7, UUID.fromString(a.value()).version());
        assertEquals(7, UUID.fromString(b.value()).version());
        assertNotEquals(a.value(), TaskId.random().value());
        assertEquals("t1", TaskId.of("t1").value());
    }

    @Test void envelopeNullTagsBecomeEmptyAndCopiesWith() {
        var e = new Envelope(TaskId.of("t"), ForkId.of("f"), "a.b", 0, 1, null,
                null, null, null, null, null, null, null, null);
        assertTrue(e.tags().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> e.tags().put("k", "v"));
        var e2 = env(1).withSequence(9).withAttempt(4);
        assertEquals(9, e2.sequence()); assertEquals(4, e2.attempt());
        assertEquals(env(1).taskId(), e2.taskId()); assertEquals("k1", e2.idempotencyKey());
        assertThrows(NullPointerException.class, () -> new Envelope(null, ForkId.of("f"), "a", 0, 1, null, null, null, null, null, null, null, null, null));
        assertThrows(NullPointerException.class, () -> new Envelope(TaskId.of("t"), null, "a", 0, 1, null, null, null, null, null, null, null, null, null));
        assertThrows(NullPointerException.class, () -> new Envelope(TaskId.of("t"), ForkId.of("f"), null, 0, 1, null, null, null, null, null, null, null, null, null));
    }

    @Test void deliveryEffectiveAttemptIsMax() {
        assertEquals(5, new Delivery(env(2), "d", 5, "w").effectiveAttempt());
        assertEquals(3, new Delivery(env(3), "d", 1, "w").effectiveAttempt());
        assertThrows(NullPointerException.class, () -> new Delivery(null, "d", 1, "w"));
        assertThrows(NullPointerException.class, () -> new Delivery(env(1), null, 1, "w"));
    }

    @Test void forkSnapshotEmptyAndLookup() {
        var s = ForkSnapshot.empty(ForkId.of("f"));
        assertEquals(0, s.version()); assertEquals(ForkState.OPEN, s.state());
        assertEquals(Integer.MAX_VALUE, s.maxTasks()); assertEquals(ResultMode.AGGREGATE, s.resultMode());
        assertNull(s.task(TaskId.of("nope"))); assertNull(s.byIdempotencyKey(null)); assertNull(s.byIdempotencyKey("x"));
        var rec = new TaskRecord(TaskId.of("t1"), TaskState.QUEUED, 0, 1, "a.b", "k1", null, null, null, null, null, false, null);
        var s2 = new ForkSnapshot(ForkId.of("f"), 1, ForkState.OPEN, 1, 1, 0, 0, 0, 0, 1, 10, ResultMode.NONE, Instant.now(), null, null, Map.of(rec.taskId(), rec), Set.of(ForkId.of("c1")));
        assertSame(rec, s2.task(rec.taskId())); assertSame(rec, s2.byIdempotencyKey("k1"));
        var s3 = new ForkSnapshot(ForkId.of("f"), 1, ForkState.OPEN, 0,0,0,0,0,0,0,10,ResultMode.NONE,null,null,null,null,null);
        assertTrue(s3.tasks().isEmpty() && s3.children().isEmpty());
        assertThrows(NullPointerException.class, () -> new ForkSnapshot(null,0,ForkState.OPEN,0,0,0,0,0,0,0,1,ResultMode.NONE,null,null,null,null,null));
    }

    @Test void claimAndOutboxAndDeadLetterValidation() {
        var c = new ClaimRequest("q", "consumer", Duration.ofSeconds(1), null);
        assertEquals(Priority.NORMAL, c.priority());
        assertThrows(NullPointerException.class, () -> new ClaimRequest(null, "c", Duration.ZERO, null));
        assertThrows(NullPointerException.class, () -> new ClaimRequest("q", null, Duration.ZERO, null));
        assertThrows(NullPointerException.class, () -> new ClaimRequest("q", "c", null, null));
        var o = new OutboxEntry("e1", TaskId.of("t"), ForkId.of("f"), "a.b", "p", Instant.now());
        assertNull(o.chainId());
        assertThrows(NullPointerException.class, () -> new OutboxEntry(null, TaskId.of("t"), ForkId.of("f"), "a", null, Instant.now()));
        assertThrows(NullPointerException.class, () -> new OutboxEntry("e", null, ForkId.of("f"), "a", null, Instant.now()));
        assertThrows(NullPointerException.class, () -> new OutboxEntry("e", TaskId.of("t"), ForkId.of("f"), null, null, Instant.now()));
        assertThrows(NullPointerException.class, () -> new OutboxEntry("e", TaskId.of("t"), ForkId.of("f"), "a", null, null));
        assertThrows(NullPointerException.class, () -> new DeadLetterEntry(null, null, Instant.now()));
        assertThrows(NullPointerException.class, () -> new DeadLetterEntry(env(1), null, null));
        assertNotNull(new DeadLetterEntry(env(1), null, Instant.now())); // error may be null
    }

    @Test void snapshotProjectionFactories() {
        var fo = SnapshotProjection.forkOnly();
        assertTrue(fo.tasks().isEmpty() && fo.idempotencyKeys().isEmpty() && !fo.includeChildren());
        var t = SnapshotProjection.task(TaskId.of("t1"));
        assertEquals(Set.of(TaskId.of("t1")), t.tasks()); assertTrue(t.idempotencyKeys().isEmpty());
        var k = SnapshotProjection.byIdempotencyKey("kk");
        assertEquals(Set.of("kk"), k.idempotencyKeys()); assertTrue(k.tasks().isEmpty());
        assertTrue(SnapshotProjection.byIdempotencyKey(null).idempotencyKeys().isEmpty());
        var f = SnapshotProjection.full();
        assertNull(f.tasks()); assertNull(f.idempotencyKeys()); assertTrue(f.includeChildren());
    }

    @Test void spawnRequestFactoriesAndNulls() {
        assertEquals(SpawnReason.ENGINE_START, SpawnRequest.engineStart(WorkerKind.PERMANENT).reason());
        assertEquals(SpawnReason.DEMAND_SIGNAL, SpawnRequest.demand(WorkerKind.ONESHOT).reason());
        assertEquals(SpawnReason.JOB_BOOTSTRAP, SpawnRequest.jobBootstrap(WorkerKind.ONESHOT).reason());
        assertThrows(NullPointerException.class, () -> new SpawnRequest(null, SpawnReason.ENGINE_START));
        assertThrows(NullPointerException.class, () -> new SpawnRequest(WorkerKind.PERMANENT, null));
    }

    @Test void taskErrorOfNullAndTruncation() {
        var e = TaskError.of(null, true);
        assertNull(e.type()); assertNull(e.message()); assertNull(e.stackTrace()); assertTrue(e.retryable());
        var ex = new IllegalStateException("boom");
        var e2 = TaskError.of(ex, false);
        assertEquals(IllegalStateException.class.getName(), e2.type()); assertEquals("boom", e2.message());
        assertTrue(e2.stackTrace().contains("TaskError") || e2.stackTrace().contains("ModelValuesTest") || !e2.stackTrace().isBlank());
        // Deep stack exceeding 4096 chars is truncated to exactly 4096
        var deep = new RuntimeException("x"); // fill frames via synthetic stack
        var frames = new StackTraceElement[300];
        for (int i = 0; i < frames.length; i++) frames[i] = new StackTraceElement("com.example.VeryLongClassNameNumber" + i, "methodNameNumber" + i, "SomeLongFileName.java", 12345);
        deep.setStackTrace(frames);
        assertEquals(4096, TaskError.of(deep, true).stackTrace().length());
    }

    @Test void retryPolicyEdgeDelays() {
        var p = RetryPolicy.exponential(5, Duration.ofMillis(100), 3.0, Duration.ofSeconds(10));
        assertEquals(Duration.ofMillis(100), p.delayForAttempt(2));
        assertEquals(Duration.ofMillis(300), p.delayForAttempt(3));
        assertEquals(Duration.ofMillis(900), p.delayForAttempt(4));
        assertEquals(Duration.ofMillis(100), p.delayForAttempt(1)); // exponent clamped at 0
        assertEquals(Duration.ofMillis(100), p.delayForAttempt(0));
        assertThrows(NullPointerException.class, () -> new RetryPolicy(1, null, 1.0, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> new RetryPolicy(1, Duration.ZERO, 1.0, null));
        assertThrows(IllegalArgumentException.class, () -> RetryPolicy.fixed(0, Duration.ZERO));
    }
}
