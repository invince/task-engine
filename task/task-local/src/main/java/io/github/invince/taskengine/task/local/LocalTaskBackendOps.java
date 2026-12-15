package io.github.invince.taskengine.task.local;

import io.github.invince.taskengine.model.DeadLetterEntry;

import io.github.invince.taskengine.model.OutboxEntry;
import java.util.Collection;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.spi.VersionGuard;

import io.github.invince.taskengine.spi.ApplyResult;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.spi.ConflictException;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.SnapshotProjection;
import io.github.invince.taskengine.model.Subscription;
import io.github.invince.taskengine.spi.TaskBackendCapabilities;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskRecord;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.TransitionPlan;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.concurrent.locks.ReentrantLock;

/**
 * In-memory TaskBackendOps: priority ready lanes, in-flight leases with a
 * reaper, a delay queue for retries, per-fork locked ledger records.
 * Not persistent: JVM exit loses everything (by design for this backend).
 */
public final class LocalTaskBackendOps implements TaskBackendOps {

    private record InFlight(String deliveryId, Envelope envelope, String consumerId,
                            int deliveryCount, long leaseDeadlineNanos) {}

    private record DelayedItem(Envelope envelope, long dueEpochMillis) implements Delayed {
        @Override public long getDelay(TimeUnit unit) {
            return unit.convert(dueEpochMillis - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
        }
        @Override public int compareTo(Delayed other) {
            return Long.compare(dueEpochMillis, ((DelayedItem) other).dueEpochMillis);
        }
    }

    private record DeadEntry(Envelope envelope, TaskError error, Instant at) {}

    static final class ForkRecord {
        final ReentrantLock lock = new ReentrantLock();
        ForkSpec spec;
        long version;
        ForkState state = ForkState.OPEN;
        long submitted, pending, succeeded, failed, cancelled, links;
        long nextSequence;
        final Map<TaskId, TaskRecord> tasks = new HashMap<>();
        final List<EncodedResult> results = new ArrayList<>();
        final Set<ForkId> children = new HashSet<>();
        ForkId parent;
        Instant createdAt;
        Instant settledAt;
        Instant expiresAt;
    }

    private final String queue;
    private final long visibilityNanos;
    private final EnumMap<Priority, BlockingDeque<Envelope>> ready = new EnumMap<>(Priority.class);
    private final Object readyLock = new Object();
    private final Map<String, InFlight> inFlight = new ConcurrentHashMap<>();
    private final Map<TaskId, Integer> deliveryCounts = new ConcurrentHashMap<>();
    private final DelayQueue<DelayedItem> delayed = new DelayQueue<>();
    private final Map<ForkId, ForkRecord> forks = new ConcurrentHashMap<>();
    private final List<DeadEntry> deadLetters = new CopyOnWriteArrayList<>();
    private final List<io.github.invince.taskengine.model.DiscardedDeadLetter> discardedDeadLetters = new CopyOnWriteArrayList<>();
    private final List<OutboxEntry> outbox = new CopyOnWriteArrayList<>();
    private final Map<String, List<Consumer<String>>> watchers = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile String metaFingerprint;
    private Thread moverThread;
    private Thread reaperThread;

    public LocalTaskBackendOps(String queue, Duration visibilityTimeout) {
        this.queue = queue;
        this.visibilityNanos = visibilityTimeout.toNanos();
        for (Priority p : Priority.values()) ready.put(p, new LinkedBlockingDeque<>());
        startBackgroundThreads();
    }

    private void startBackgroundThreads() {
        moverThread = Thread.ofVirtual().name("taskengine-local-delay-" + queue).start(() -> {
            while (!closed.get()) {
                try {
                    DelayedItem item = delayed.poll(200, TimeUnit.MILLISECONDS);
                    if (item != null) {
                        synchronized (readyLock) { ready.get(priorityOf(item.envelope())).offer(item.envelope()); }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        reaperThread = Thread.ofVirtual().name("taskengine-local-reaper-" + queue).start(() -> {
            while (!closed.get()) {
                try { Thread.sleep(100); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
                long now = System.nanoTime();
                for (InFlight f : inFlight.values()) {
                    if (f.leaseDeadlineNanos() < now && inFlight.remove(f.deliveryId(), f)) {
                        synchronized (readyLock) { ready.get(priorityOf(f.envelope())).offer(f.envelope()); }
                    }
                }
                expireForks();
            }
        });
    }

    private void expireForks() {
        Instant now = Instant.now();
        for (ForkRecord r : forks.values()) {
            r.lock.lock();
            try {
                if ((r.state == ForkState.DONE || r.state == ForkState.CANCELLED)
                        && r.expiresAt != null && now.isAfter(r.expiresAt)) {
                    r.state = ForkState.EXPIRED;
                    r.tasks.clear();
                    r.results.clear();
                    r.children.clear();
                }
            } finally { r.lock.unlock(); }
        }
    }

    private static Priority priorityOf(Envelope e) {
        return e.priority() == null ? Priority.NORMAL : e.priority();
    }

    // --- delivery ---
    @Override
    public Delivery claim(ClaimRequest request) throws InterruptedException {
        long deadline = System.nanoTime() + request.timeout().toNanos();
        while (true) {
            Envelope env;
            synchronized (readyLock) {
                env = pollLaneLocked();
                if (env != null) {
                    String deliveryId = UUID.randomUUID().toString();
                    int count = deliveryCounts.merge(env.taskId(), 1, Integer::sum);
                    InFlight f = new InFlight(deliveryId, env, request.consumerId(), count,
                            System.nanoTime() + visibilityNanos);
                    inFlight.put(deliveryId, f);
                    return new Delivery(env, deliveryId, count, request.consumerId());
                }
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return null;
            Thread.sleep(Math.min(10, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))));
        }
    }

    private Envelope pollLaneLocked() {
        for (Priority p : new Priority[]{Priority.HIGH, Priority.NORMAL, Priority.LOW}) {
            Envelope env = ready.get(p).pollFirst();
            if (env != null) return env;
        }
        return null;
    }

    @Override
    public void renew(Delivery delivery) {
        if (LocalFaults.renewalPaused()) return; // test hook: lease will expire
        InFlight f = inFlight.get(delivery.deliveryId());
        if (f != null) {
            // replace lease deadline (record field is volatile via new entry)
            inFlight.put(f.deliveryId(), new InFlight(f.deliveryId(), f.envelope(), f.consumerId(),
                    f.deliveryCount(), System.nanoTime() + visibilityNanos));
        }
    }

    @Override
    public void ack(Delivery delivery) {
        // Test hooks (docs/04 §1.2): suppressing the ack simulates a crash
        // after the terminal plan landed; the delivery stays inFlight until
        // its lease expires and it is redelivered (then SKIP_TERMINAL/STALE
        // fencing in onStart discards it without re-executing).
        if (LocalFaults.consumeCrashAfterExecute() || LocalFaults.consumeDropNextAck()) return;
        inFlight.remove(delivery.deliveryId());
    }

    @Override
    public void nack(Delivery delivery, NackAction action) {
        ack(delivery);
        if (action == NackAction.RETRY) {
            delayed.offer(new DelayedItem(delivery.envelope(), System.currentTimeMillis()));
        } else {
            deadLetters.add(new DeadEntry(delivery.envelope(),
                    new TaskError("NACK", null, "dead-lettered via nack", false, null), Instant.now()));
        }
    }

    @Override
    public BrokerStatus status() {
        long readyCount = 0;
        synchronized (readyLock) {
            for (BlockingDeque<Envelope> lane : ready.values()) readyCount += lane.size();
        }
        return new BrokerStatus(queue, readyCount, inFlight.size(), delayed.size(), deadLetters.size());
    }

    // --- ledger ---
    @Override
    public ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection) {
        ForkRecord r = forks.get(fork);
        if (r == null) return ForkSnapshot.empty(fork);
        r.lock.lock();
        try {
            Map<TaskId, TaskRecord> tasks = filterTasks(r, projection);
            Set<ForkId> children = projection.includeChildren() ? Set.copyOf(r.children) : Set.of();
            return new ForkSnapshot(fork, r.version, r.state, r.submitted, r.pending, r.succeeded,
                    r.failed, r.cancelled, r.links, r.nextSequence,
                    r.spec != null ? r.spec.maxTasks() : Integer.MAX_VALUE,
                    r.spec != null ? r.spec.resultMode() : ResultMode.AGGREGATE,
                    r.createdAt, r.settledAt, r.parent, tasks, children);
        } finally { r.lock.unlock(); }
    }

    private Map<TaskId, TaskRecord> filterTasks(ForkRecord r, SnapshotProjection p) {
        if (p.tasks() == null && p.idempotencyKeys() == null) return Map.copyOf(r.tasks);
        Map<TaskId, TaskRecord> out = new HashMap<>();
        if (p.tasks() != null) {
            for (TaskId id : p.tasks()) {
                TaskRecord rec = r.tasks.get(id);
                if (rec != null) out.put(id, rec);
            }
        }
        if (p.idempotencyKeys() != null) {
            for (TaskRecord rec : r.tasks.values()) {
                if (rec.idempotencyKey() != null && p.idempotencyKeys().contains(rec.idempotencyKey())) {
                    out.put(rec.taskId(), rec);
                }
            }
        }
        return Map.copyOf(out);
    }

    @Override
    public ApplyResult apply(TransitionPlan plan) {
        // Test hook: fail the whole plan atomically (no mutation), as a version
        // conflict would; the core ledger recomputes and reapplies.
        if (LocalFaults.consumeFailLedgerWriteOnce()) {
            throw new ConflictException("injected ledger write failure (LocalFaults)");
        }
        ForkRecord r = forks.computeIfAbsent(plan.fork(), id -> new ForkRecord());
        boolean settledNow = false;
        r.lock.lock();
        try {
            if (plan.guard() == VersionGuard.REQUIRED
                    && r.version != plan.expectedVersion()) {
                throw new ConflictException("fork " + plan.fork() + " version " + r.version
                        + " != expected " + plan.expectedVersion());
            }
            // Terminal fencing (mirrors the Redis Lua attempt/state checks):
            // completion-class plans are computed from a snapshot that may be
            // stale by apply time (duplicate/racing executions). If the task
            // already reached a terminal state, drop the whole late plan —
            // otherwise a stale SetTask resurrects the record (e.g. SUCCEEDED
            // overwritten back to READY) and its UpdateFork delta decrements
            // pending a second time, settling the fork while the task's
            // result is filtered out of join snapshots.
            for (var mutation : plan.mutations()) {
                if (mutation instanceof TransitionPlan.Mutation.SetTask s) {
                    var prev = r.tasks.get(s.task());
                    if (prev != null && isTerminal(prev.state())) {
                        return new ApplyResult(r.version, plan.sequence());
                    }
                }
            }
            for (var mutation : plan.mutations()) {
                applyMutation(r, mutation);
            }
            r.version++;
            settledNow = r.state == ForkState.DONE || r.state == ForkState.CANCELLED;
            long version = r.version;
            // publish after unlock below using settledNow flag captured
            if (settledNow) {
                // notify outside lock after this block via thread-local-ish flag
            }
            return new ApplyResult(version, plan.sequence());
        } finally {
            r.lock.unlock();
            if (settledNow) publish("fork:" + plan.fork().value() + ":settled", "settled");
        }
    }

    private static boolean isTerminal(TaskState s) {
        return s == TaskState.SUCCEEDED || s == TaskState.FAILED
                || s == TaskState.CANCELLED || s == TaskState.DEAD_LETTERED;
    }

    private void applyMutation(ForkRecord r, TransitionPlan.Mutation mutation) {
        if (mutation instanceof TransitionPlan.Mutation.CreateFork c) {
            if (r.spec == null) {
                r.spec = c.spec();
                r.createdAt = Instant.now();
            }
        } else if (mutation instanceof TransitionPlan.Mutation.Enqueue e) {
            TaskRecord prev = r.tasks.get(e.envelope().taskId());
            r.nextSequence = Math.max(r.nextSequence, e.envelope().sequence());
            if (prev != null) {
                r.tasks.put(prev.taskId(), new TaskRecord(prev.taskId(), prev.state(), prev.attempt(),
                        e.envelope().sequence(), e.envelope().typeId(), e.envelope().idempotencyKey(),
                        prev.error(), prev.visibleAt(), prev.owner(), prev.startedAt(), prev.finishedAt(),
                        prev.cancelRequested(), e.envelope().route()));
            }
            synchronized (readyLock) { ready.get(priorityOf(e.envelope())).offer(e.envelope()); }
        } else if (mutation instanceof TransitionPlan.Mutation.SetTask s) {
            TaskRecord prev = r.tasks.get(s.task());
            TaskRecord updated = new TaskRecord(s.task(), s.state(), s.attempt(),
                    prev != null ? prev.sequence() : 0,
                    prev != null ? prev.typeId() : inferType(r, s.task()),
                    prev != null ? prev.idempotencyKey() : null,
                    s.error(), s.visibleAt(), s.owner(),
                    s.startedAt() != null ? s.startedAt() : (prev != null ? prev.startedAt() : null),
                    s.finishedAt(), s.cancelRequested(), prev != null ? prev.route() : null);
            // sequence/type/idemKey are set at submit time via a dedicated path below
            r.tasks.put(s.task(), updated);
        } else if (mutation instanceof TransitionPlan.Mutation.AppendResult a) {
            boolean dup = r.results.stream().anyMatch(x -> x.taskId().equals(a.task()));
            if (!dup) {
                TaskRecord rec = r.tasks.get(a.task());
                r.results.add(new EncodedResult(a.sequence(), a.task(),
                        rec != null ? rec.typeId() : "?", a.result()));
            }
        } else if (mutation instanceof TransitionPlan.Mutation.UpdateFork u) {
            r.pending = Math.max(0, r.pending + u.pendingDelta());
            r.succeeded += u.succeededDelta();
            r.failed += u.failedDelta();
            r.cancelled += u.cancelledDelta();
            r.submitted += u.submittedDelta();
            r.links += u.linksDelta();
            if (u.state() != null) {
                r.state = u.state();
                if ((u.state() == ForkState.DONE || u.state() == ForkState.CANCELLED) && u.settledAt() != null) {
                    r.settledAt = u.settledAt();
                    Duration retention = r.spec != null && r.spec.retention() != null
                            ? r.spec.retention() : Duration.ofHours(24);
                    r.expiresAt = u.settledAt().plus(retention);
                }
            }
            // Atomic settle re-check inside apply: closes the seal-vs-last-completion
            // race where both sides decided from stale snapshots (see docs/13).
            if (r.state == ForkState.SEALED && r.pending == 0) {
                r.state = ForkState.DONE;
                r.settledAt = Instant.now();
                Duration retention = r.spec != null && r.spec.retention() != null
                        ? r.spec.retention() : Duration.ofHours(24);
                r.expiresAt = r.settledAt.plus(retention);
            }
            if (u.pendingDelta() != 0 || u.submittedDelta() != 0) {
                // sequence allocation is carried by the submitted task's SetTask sequence
            }
        } else if (mutation instanceof TransitionPlan.Mutation.WriteDeadLetter w) {
            deadLetters.add(new DeadEntry(w.envelope(), w.error(), Instant.now()));
        } else if (mutation instanceof TransitionPlan.Mutation.AppendOutbox a) {
            outbox.add(a.entry());
        } else if (mutation instanceof TransitionPlan.Mutation.ScheduleDelayed sd) {
            long due = sd.dueAt().toEpochMilli();
            delayed.offer(new DelayedItem(sd.envelope(), due));
        } else if (mutation instanceof TransitionPlan.Mutation.LinkChild l) {
            r.children.add(l.child());
        } else if (mutation instanceof TransitionPlan.Mutation.CancelSubtree) {
            cancelSubtreeLocked(r);
        }
    }

    private String inferType(ForkRecord r, TaskId task) {
        // type/sequence/idempotency are patched in at submit by submitTaskRecord below
        return "?";
    }

    private void cancelSubtreeLocked(ForkRecord r) {
        for (TaskRecord rec : List.copyOf(r.tasks.values())) {
            if (rec.state() == TaskState.QUEUED || rec.state() == TaskState.READY) {
                r.tasks.put(rec.taskId(), new TaskRecord(rec.taskId(), TaskState.CANCELLED, rec.attempt(),
                        rec.sequence(), rec.typeId(), rec.idempotencyKey(), rec.error(), null, rec.owner(),
                        rec.startedAt(), Instant.now(), true, rec.route()));
                r.pending = Math.max(0, r.pending - 1);
                r.cancelled++;
            } else if (rec.state() == TaskState.RUNNING) {
                r.tasks.put(rec.taskId(), new TaskRecord(rec.taskId(), TaskState.RUNNING, rec.attempt(),
                        rec.sequence(), rec.typeId(), rec.idempotencyKey(), rec.error(), rec.visibleAt(),
                        rec.owner(), rec.startedAt(), null, true, rec.route()));
            }
        }
    }

    @Override
    public List<EncodedResult> results(ForkId fork, long afterSequence, int limit) {
        ForkRecord r = forks.get(fork);
        if (r == null) return List.of();
        r.lock.lock();
        try {
            return r.results.stream()
                    .filter(x -> x.sequence() > afterSequence)
                    .sorted(Comparator.comparingLong(EncodedResult::sequence))
                    .limit(limit)
                    .toList();
        } finally { r.lock.unlock(); }
    }

    @Override
    public Optional<String> queueFingerprint() { return Optional.ofNullable(metaFingerprint); }

    @Override
    public synchronized boolean storeQueueFingerprint(String fingerprint, boolean overwriteIfNewerSchema) {
        if (metaFingerprint == null) { metaFingerprint = fingerprint; return true; }
        if (overwriteIfNewerSchema && schemaOf(fingerprint) > schemaOf(metaFingerprint)) {
            metaFingerprint = fingerprint; return true;
        }
        return false;
    }

    private static int schemaOf(String fp) {
        int colon = fp.indexOf(':');
        if (!fp.startsWith("v") || colon < 0) return 0;
        try { return Integer.parseInt(fp.substring(1, colon)); } catch (NumberFormatException e) { return 0; }
    }

    @Override
    public void schedule(Envelope envelope, Instant dueAt) {
        delayed.offer(new DelayedItem(envelope, dueAt.toEpochMilli()));
    }

    @Override
    public Subscription watch(String channel, Consumer<String> listener) {
        watchers.computeIfAbsent(channel, c -> new CopyOnWriteArrayList<>()).add(listener);
        return () -> {
            List<Consumer<String>> l = watchers.get(channel);
            if (l != null) l.remove(listener);
        };
    }

    @Override
    public void publish(String channel, String event) {
        List<Consumer<String>> l = watchers.getOrDefault(channel, List.of());
        for (Consumer<String> c : l) {
            try { c.accept(event); } catch (RuntimeException ignored) {}
        }
    }

    @Override
    public TaskBackendCapabilities capabilities() {
        return new TaskBackendCapabilities(false, true);
    }

    /** Test/ops visibility into dead letters. */
    @Override
    public List<DeadLetterEntry> listDeadLetters(int limit) {
        if (limit <= 0) return List.of();
        return deadLetters.stream().limit(limit)
                .map(d -> new DeadLetterEntry(d.envelope(), d.error(), d.at()))
                .toList();
    }

    @Override
    public boolean removeDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        return deadLetters.removeIf(d -> d.envelope().taskId().equals(taskId));
    }

    @Override
    public boolean discardDeadLetter(DeadLetterEntry entry, String reason) {
        boolean removed = deadLetters.removeIf(d -> d.envelope().taskId().equals(entry.envelope().taskId()));
        if (removed) {
            discardedDeadLetters.add(new io.github.invince.taskengine.model.DiscardedDeadLetter(
                    entry, reason, Instant.now()));
        }
        return removed;
    }

    @Override
    public List<io.github.invince.taskengine.model.DiscardedDeadLetter> listDiscardedDeadLetters(int limit) {
        if (limit <= 0) return List.of();
        return discardedDeadLetters.stream().limit(limit).toList();
    }

    @Override
    public List<OutboxEntry> pollOutbox(int limit) {
        if (limit <= 0) return List.of();
        synchronized (outbox) {
            return outbox.stream().limit(limit).toList();
        }
    }

    @Override
    public void markOutboxSent(Collection<String> entryIds) {
        var ids = new HashSet<>(entryIds);
        synchronized (outbox) {
            outbox.removeIf(e -> ids.contains(e.entryId()));
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            if (moverThread != null) moverThread.interrupt();
            if (reaperThread != null) reaperThread.interrupt();
        }
    }
}
