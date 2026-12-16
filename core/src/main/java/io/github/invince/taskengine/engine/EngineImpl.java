package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.model.DeadLetterEntry;
import java.util.Collection;

import io.github.invince.taskengine.api.DrainResult;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.RouteDecision;
import io.github.invince.taskengine.model.TaskId;
import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.spi.EngineBackend;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.EngineStatus;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.spi.ForkLedger;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.spi.TaskBroker;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.MonitorLifecycle;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import io.github.invince.taskengine.spi.NoOpMonitorBackendOps;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.api.OutboxDeliveryListener;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Default TaskEngine implementation over an assembled EngineBackend. */
@Slf4j
public final class EngineImpl implements TaskEngine {

    private final EngineBackend backend;
    private final EngineConfig config;
    private final HandlerRegistry registry;
    private final Codec codec;
    private final LifecycleChain lifecycleChain;
    private final WorkerSupervisor supervisor;
    private final Map<String, Delivery> inFlightDeliveries = new ConcurrentHashMap<>();
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicBoolean paused = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final String instanceId;
    private ScheduledExecutorService renewer;
    private ScheduledExecutorService outboxRelay;
    /** Single user-outbox target (see TaskEngine.bindOutboxTarget); null = deliver to self. */
    private volatile TaskEngine outboxTarget;
    /** Internal chain-continuation routing only (next-stage type -> stage engine). */
    private final Map<String, TaskEngine> chainTargets = new ConcurrentHashMap<>();
    private volatile OutboxDeliveryListener outboxDeliveryListener;

    /** Optional observability hook invoked after relay submits a notification task. */
    public void setOutboxDeliveryListener(OutboxDeliveryListener listener) {
        this.outboxDeliveryListener = listener;
    }

    /** Full fork snapshot (join polling / status inspection). */
    public ForkSnapshot snapshotFork(ForkId forkId) {
        return ledger().snapshot(forkId);
    }

    /** Decoded results recorded for a fork, in sequence order. */
    public List<EncodedResult> forkResults(ForkId forkId) {
        return ledger().results(forkId, 0, 100_000);
    }

    /** Snapshot of pending outbox entries (chain join/cancel bookkeeping). */
    @Override
    public List<OutboxEntry> pollOutboxEntries(int limit) {
        return backend.taskOps().pollOutbox(limit);
    }

    /** Aggregated monitor store (separate call from taskOps/workerOps), or NoOp when not wired. */
    public MonitorBackendOps monitorOps() {
        var ops = backend.monitorOps();
        return ops == null ? new NoOpMonitorBackendOps() : ops;
    }

    /** Monitor aggregates for this engine's queue since {@code since} (zeros when monitor is NoOp). */
    public MonitorSnapshot monitorSnapshot(Instant since) {
        return monitorOps().snapshot(config.queue(), since);
    }

    /** Recent monitor events for this engine's queue, newest first. */
    public List<MonitorEvent> monitorEvents(MonitorQuery query) {
        var q = query.queue() == null ? new MonitorQuery(config.queue(), query.typeId(), query.kind(), query.since(), query.limit()) : query;
        return monitorOps().list(q);
    }

    /** Discard pending outbox entries by id without delivering them. */
    @Override
    public void discardOutboxEntries(Collection<String> entryIds) {
        backend.taskOps().markOutboxSent(entryIds);
    }

    /** Cancel a fork by id (chain cascade cancel); false when already terminal/unknown. */
    public boolean cancelFork(ForkId forkId, String reason) {
        boolean cancelled = ledger().cancel(forkId, TaskError.of(new IllegalStateException(reason), false));
        signalForkCancellation(forkId);
        return cancelled;
    }

    /** Live cancellation tokens by task, for cooperative cancel propagation. */
    private final java.util.concurrent.ConcurrentHashMap<io.github.invince.taskengine.model.TaskId,
            io.github.invince.taskengine.api.CancellationToken> liveTokens =
            new java.util.concurrent.ConcurrentHashMap<>();

    void registerToken(io.github.invince.taskengine.model.TaskId taskId,
                       io.github.invince.taskengine.api.CancellationToken token) {
        liveTokens.put(taskId, token);
    }

    void unregisterToken(io.github.invince.taskengine.model.TaskId taskId,
                         io.github.invince.taskengine.api.CancellationToken token) {
        liveTokens.remove(taskId, token);
    }

    /**
     * Cooperatively cancel running attempts of a fork: tokens flip and their
     * owner threads are interrupted (docs/09 §6 — handlers observe cancel and
     * roll back; the worker then records the terminal CANCELLED state).
     */
    void signalForkCancellation(ForkId forkId) {
        io.github.invince.taskengine.model.ForkSnapshot snap = ledger().snapshot(forkId);
        for (var taskId : snap.tasks().keySet()) {
            var token = liveTokens.get(taskId);
            if (token != null) token.cancel();
        }
    }

    /**
     * Bind the single delivery target for user outbox entries: they are
     * delivered to {@code target} instead of this engine. Binding is an
     * assembly-time decision, so a missing/wrong target fails at wiring time.
     */
    public void bindOutboxTarget(TaskEngine target) {
        this.outboxTarget = Objects.requireNonNull(target, "target");
    }

    @Override
    public void bindChainTarget(String typeId, TaskEngine target) {
        chainTargets.put(Objects.requireNonNull(typeId, "typeId"), Objects.requireNonNull(target, "target"));
    }

    /**
     * Relay/enqueue routing: a type registered as a chain next-stage goes to
     * that stage engine; anything else goes to the single user outbox target
     * (or this engine itself when unbound). Chain takes precedence: a type
     * that is both a stage and the outbox target's type resolves to the stage.
     */
    TaskEngine outboxTargetFor(String typeId) {
        TaskEngine chainTarget = chainTargets.get(typeId);
        if (chainTarget != null) return chainTarget;
        TaskEngine target = outboxTarget;
        return target != null ? target : this;
    }

    TaskEngine outboxTargetFor(OutboxEntry entry) {
        return outboxTargetFor(entry.typeId());
    }

    public EngineImpl(EngineBackend backend, EngineConfig config, HandlerRegistry registry, Codec codec) {
        this(backend, config, registry, codec, List.of());
    }

    public EngineImpl(EngineBackend backend, EngineConfig config, HandlerRegistry registry, Codec codec,
                      List<TaskLifecycle> engineHooks) {
        Objects.requireNonNull(registry, "registry");
        if (registry.typeIds().size() != 1) {
            // Default engine serves exactly one task type: slots/priorities are
            // queue-global, so fairness across types cannot be guaranteed inside
            // one engine. Separate engines per type; a multi-type engine variant
            // with per-type slot reservation is a later extension.
            throw new IllegalArgumentException("default engine serves exactly one task type, got "
                    + registry.typeIds().size() + ": " + registry.typeIds()
                    + "; register separate engines per type");
        }
        this.backend = backend;
        this.config = config;
        this.registry = registry;
        this.codec = codec;
        // Monitor implantation: when the aggregated backend carries a real
        // monitor store, splice MonitorLifecycle in as the first engine hook
        // (before user hooks, so user hooks observe post-record state).
        // NoOpMonitorBackendOps (the default) adds nothing.
        List<TaskLifecycle> hooks = engineHooks;
        MonitorBackendOps monitorOps = backend.monitorOps();
        if (monitorOps != null && !(monitorOps instanceof NoOpMonitorBackendOps)) {
            hooks = new ArrayList<>();
            hooks.add(new MonitorLifecycle(monitorOps, config.queue()));
            hooks.addAll(engineHooks);
        }
        this.lifecycleChain = new LifecycleChain(hooks);
        this.instanceId = config.queue() + "@" + ForkId.random().value();
        this.supervisor = new WorkerSupervisor(this, backend.workerOps());
    }

    // --- accessors used by the worker loop ---
    HandlerRegistry registry() { return registry; }

    /** Whether this engine has the given task type registered. */
    @Override
    public boolean hasType(String typeId) { return registry.typeIds().contains(typeId); }

    @Override
    public Optional<TaskType<?, ?>> soleType() {
        var ids = registry.typeIds();
        return ids.size() == 1 ? findType(ids.get(0)) : Optional.empty();
    }

    @Override
    public Optional<TaskType<?, ?>> findType(String typeId) {
        try {
            return Optional.of(registry().get(typeId));
        } catch (RuntimeException unknown) {
            return Optional.empty();
        }
    }
    Codec codec() { return codec; }
    TaskBroker broker() { return backend.broker(); }
    ForkLedger ledger() { return backend.ledger(); }
    LifecycleChain lifecycleChain() { return lifecycleChain; }
    String instanceId() { return instanceId; }
    int inFlightCount() { return inFlight.get(); }

    void registerInFlight(Delivery d) {
        inFlightDeliveries.put(d.deliveryId(), d);
        inFlight.incrementAndGet();
    }

    boolean isConsumerBusy(String consumerId) {
        return inFlightDeliveries.values().stream().anyMatch(d -> consumerId.equals(d.consumerId()));
    }

    void unregisterInFlight(Delivery d) {
        if (inFlightDeliveries.remove(d.deliveryId()) != null) inFlight.decrementAndGet();
    }

    void renewDelivery(Delivery d) {
        try { backend.broker().renew(d); } catch (RuntimeException e) { log.debug("renew failed", e); }
    }

    void runWorker(String consumerId, WorkerKind kind, WorkerSupervisor sup) {
        new Worker(this, consumerId, kind, sup).run();
    }

    void onTaskSubmitted() { supervisor.evaluateDemand(); }

    // --- TaskEngine ---
    @Override public String name() { return config.queue(); }
    @Override public EngineConfig config() { return config; }

    @Override
    public <R> Fork<R> fork(ForkOptions options) {
        return new ForkImpl<>(this, options);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <I, O> TaskRef dispatch(TaskType<I, O> type, I input) {
        Fork<O> fork = fork(ForkOptions.defaults("dispatch:" + type.id()));
        TaskRef ref = fork.submit(type, input);
        fork.seal();
        return ref;
    }

    @Override
    public <I, O> O call(TaskType<I, O> type, I input, Duration timeout) {
        Fork<O> fork = fork(ForkOptions.defaults("call:" + type.id()));
        fork.submit(type, input);
        fork.seal();
        var joined = fork.join(timeout).requireAllSucceeded();
        if (joined.results().size() != 1) {
            throw new IllegalStateException("call expected exactly one result, got " + joined.results().size());
        }
        return joined.results().get(0).value();
    }

    @Override
    public void start() {
        if (started.compareAndSet(false, true)) {
            try {
                for (String warning : backend.taskOps().startupWarnings(config.maxSlots())) {
                    log.warn("[{}] {}", config.queue(), warning);
                }
                validateFingerprint();
                supervisor.start();
                startRenewer();
                startOutboxRelay();
            } catch (RuntimeException e) {
                // Roll back so a later start() can retry instead of silently
                // no-op'ing on a never-started engine.
                started.set(false);
                throw e;
            }
        }
    }

    private void validateFingerprint() {
        String fp = registry.fingerprint(codec.contentType(), config.schemaVersion());
        var stored = backend.taskOps().queueFingerprint();
        if (stored.isEmpty()) {
            if (config.fingerprintWriter()) {
                boolean storedNow = backend.taskOps().storeQueueFingerprint(fp, false);
                log.info("queue meta fingerprint initialised queue={} fp={} stored={}", config.queue(), fp, storedNow);
            }
            return;
        }
        String existing = stored.get();
        if (existing.equals(fp)) return;
        if (config.fingerprintWriter() && schemaOf(fp) > schemaOf(existing)) {
            log.warn("queue meta fingerprint updated by writer queue={} {} -> {}", config.queue(), existing, fp);
            backend.taskOps().storeQueueFingerprint(fp, true);
            return;
        }
        throw new IllegalStateException("registry fingerprint mismatch for queue " + config.queue()
                + ": meta=" + existing + " local=" + fp
                + " (main producer publishes first and updates meta; see docs on rolling upgrade)");
    }

    private static int schemaOf(String fingerprint) {
        int colon = fingerprint.indexOf(':');
        if (!fingerprint.startsWith("v") || colon < 0) return 0;
        try { return Integer.parseInt(fingerprint.substring(1, colon)); }
        catch (NumberFormatException e) { return 0; }
    }

    private void startRenewer() {
        long periodMs = Math.max(10, config.visibilityTimeout().toMillis() / 3);
        ThreadFactory daemon = r -> {
            Thread t = new Thread(r, "taskengine-renewer-" + config.queue());
            t.setDaemon(true);
            return t;
        };
        renewer = Executors.newSingleThreadScheduledExecutor(daemon);
        renewer.scheduleAtFixedRate(() -> {
            for (Delivery d : inFlightDeliveries.values()) {
                try { backend.broker().renew(d); } catch (RuntimeException e) { log.debug("renew failed", e); }
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Same-engine outbox relay: polls pending entries persisted with terminal
     * transitions and delivers each as a notification task (own fork) of the
     * entry type registered in this engine. At-least-once: an entry is marked
     * sent only after the notification submit is acked; a crash in between
     * redelivers with the same entryId (idempotency key + tag).
     */
    private void startOutboxRelay() {
        long periodMs = Math.max(10, config.outboxPollInterval().toMillis());
        ThreadFactory daemon = r -> {
            Thread t = new Thread(r, "taskengine-outbox-" + config.queue());
            t.setDaemon(true);
            return t;
        };
        outboxRelay = Executors.newSingleThreadScheduledExecutor(daemon);
        outboxRelay.scheduleWithFixedDelay(this::pollOutboxOnce, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    private void pollOutboxOnce() {
        if (paused.get() || supervisor.isRetiring() || closed.get()) return;
        try {
            for (var entry : backend.taskOps().pollOutbox(16)) {
                deliverOutboxEntry(entry);
            }
        } catch (RuntimeException e) {
            log.debug("outbox poll failed queue={}", config.queue(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private void deliverOutboxEntry(OutboxEntry entry) {
        // Delivery target: the engine bound for this type at assembly time,
        // or this engine when no binding exists for the type.
        TaskEngine target = outboxTargetFor(entry);
        var foundType = target.findType(entry.typeId());
        if (foundType.isEmpty()) {
            // Poison entry (type not registered on target engine): drop to avoid a spin loop.
            log.error("outbox entry type not registered, dropping entryId={} type={}", entry.entryId(), entry.typeId());
            backend.taskOps().markOutboxSent(List.of(entry.entryId()));
            return;
        }
        @SuppressWarnings("unchecked")
        TaskType<Object, Object> type = (TaskType<Object, Object>) foundType.get();
        var fork = target.fork(ForkOptions.defaults("outbox:" + entry.typeId()));
        var tags = new HashMap<>(Map.of(
                "outbox.entryId", entry.entryId(),
                "outbox.sourceTaskId", entry.sourceTask().value(),
                "outbox.sourceForkId", entry.sourceFork().value()));
        if (entry.chainId() != null) tags.put("chain.id", entry.chainId());
        var options = TaskOptions.builder()
                .idempotencyKey(entry.entryId())
                .tags(tags)
                .build();
        var submitted = fork.submit(type, entry.payload(), options);
        fork.seal();
        var listener = outboxDeliveryListener;
        if (listener != null) {
            try { listener.onDelivered(entry, target, submitted); }
            catch (RuntimeException e) { log.warn("outbox delivery listener failed entryId={}", entry.entryId(), e); }
        }
        backend.taskOps().markOutboxSent(List.of(entry.entryId()));
    }

    @Override public void pause() { paused.set(true); }
    @Override public void resume() { paused.set(false); supervisor.evaluateDemand(); }
    @Override public boolean isPaused() { return paused.get(); }

    @Override public void retire() { supervisor.retire(); }

    @Override
    public DrainResult drain(Duration timeout) {
        // Drain window: keep (or resume) claiming so queued and delayed-retry
        // work can actually settle within the timeout (docs/04 §1.1). Pausing
        // first would freeze ready/delayed counts and make "drained" unreachable
        // whenever work remains. When the window ends — drained or timed out —
        // pause again so no new work is claimed; anything left is reclaimed via
        // lease expiry by other nodes (docs/04 §3.2 scale-in).
        paused.set(false);
        supervisor.evaluateDemand();
        long deadline = System.nanoTime() + timeout.toNanos();
        BrokerStatus status = backend.broker().status();
        boolean interrupted = false;
        while (System.nanoTime() < deadline) {
            supervisor.evaluateDemand();
            status = backend.broker().status();
            // status.inFlight() (broker PEL) matters: between a broker claim
            // and registerInFlight there is a window where ready/delayed are
            // already 0 and the engine counter has not been bumped yet — the
            // delivery exists only in the PEL. Breaking there would pause
            // claiming with work still pending.
            if (status.ready() == 0 && status.inFlight() == 0 && inFlight.get() == 0 && status.delayed() == 0) break;
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); interrupted = true; break; }
        }
        paused.set(true);
        if (!interrupted) status = backend.broker().status();
        return new DrainResult(
                status.ready(), inFlight.get(), status.delayed(), 0);
    }

    @Override
    public boolean awaitQuiescence(Duration timeout) {
        try {
            supervisor.quiescence().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override public void requestWorker(WorkerKind kind) { supervisor.requestWorker(kind); }

    @Override
    public List<DeadLetterEntry> listDeadLetters(int limit) {
        return backend.taskOps().listDeadLetters(limit);
    }

    @Override
    public Fork<?> replayDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        var entry = findDeadLetter(taskId);
        var type = registry.get(entry.envelope().typeId());
        var builder = io.github.invince.taskengine.api.TaskOptions.builder()
                .idempotencyKey("dlq-replay:" + taskId.value());
        var env = entry.envelope();
        if (env.deadline() != null && env.submittedAt() != null) {
            var window = java.time.Duration.between(env.submittedAt(), env.deadline());
            if (!window.isNegative()) {
                builder.deadline(java.time.Instant.now().plus(window));
            }
        }
        @SuppressWarnings("unchecked")
        var fork = (Fork<Object>) fork(ForkOptions.defaults("dlq-replay"));
        fork.submit((io.github.invince.taskengine.api.TaskType<Object, Object>) type, env.payload(), builder.build());
        fork.seal();
        backend.taskOps().removeDeadLetter(taskId);
        return fork;
    }

    @Override
    public void discardDeadLetter(io.github.invince.taskengine.model.TaskId taskId, String reason) {
        var entry = findDeadLetter(taskId);
        backend.taskOps().discardDeadLetter(entry, reason);
    }

    @Override
    public List<io.github.invince.taskengine.model.DiscardedDeadLetter> listDiscardedDeadLetters(int limit) {
        return backend.taskOps().listDiscardedDeadLetters(limit);
    }

    private DeadLetterEntry findDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        return backend.taskOps().listDeadLetters(1000).stream()
                .filter(d -> d.envelope().taskId().equals(taskId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("no dead letter for task " + taskId));
    }

    @Override
    public EngineStatus status() {
        return new EngineStatus(config.queue(), config.queue(), backend.broker().status(),
                supervisor.activeCount(), paused.get(), supervisor.isRetiring());
    }

    @Override
    public void stop() {
        supervisor.stopAll(config.abortOnClose());
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            stop();
            if (renewer != null) renewer.shutdownNow();
            if (outboxRelay != null) outboxRelay.shutdownNow();
            backend.close();
        }
    }


    /** Routed entry used by RoutedEngine (routing package): submits with a persisted route decision. */
    @SuppressWarnings("unchecked")
    public <I, O> TaskRef submitRouted(
            Fork<O> fork, TaskType<I, O> type, I input,
            TaskOptions opts,
            RouteDecision route) {
        if (!(fork instanceof ForkImpl)) {
            throw new IllegalArgumentException("submitRouted requires an engine-owned fork");
        }
        return ((ForkImpl<O>) fork).submitWithRoute(type, input, opts, route);
    }

    Envelope buildEnvelope(TaskId taskId, Fork<?> fork, TaskType<?, ?> type,
                           Object payload, TaskOptions options,
                           RouteDecision route) {
        RetryPolicy policy = options.retryPolicy() != null ? options.retryPolicy()
                : type.retryPolicy() != null ? type.retryPolicy() : config.defaultRetry();
        if (policy.maxAttempts() > 10_000) {
            throw new IllegalArgumentException("retry policy maxAttempts exceeds engine cap: " + policy.maxAttempts());
        }
        Instant deadline = options.deadline();
        if (deadline == null && type.defaultTimeout() != null) {
            deadline = Instant.now().plus(type.defaultTimeout());
        }
        return new Envelope(taskId, fork.id(), type.id(), 0, 1, payload, policy,
                options.idempotencyKey(), options.priority(), deadline, options.tags(), Instant.now(),
                options.traceparent(), route);
    }
}
