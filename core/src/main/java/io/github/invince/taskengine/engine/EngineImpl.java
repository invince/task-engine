package io.github.invince.taskengine.engine;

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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
    private volatile java.util.function.Function<String, TaskEngine> outboxTargetResolver;

    /** Wired by EngineManager so relay can deliver entries to their target engine. */
    public void setOutboxTargetResolver(java.util.function.Function<String, TaskEngine> resolver) {
        this.outboxTargetResolver = resolver;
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
        this.lifecycleChain = new LifecycleChain(engineHooks);
        this.instanceId = config.queue() + "@" + ForkId.random().value();
        this.supervisor = new WorkerSupervisor(this, backend.workerOps());
    }

    // --- accessors used by the worker loop ---
    HandlerRegistry registry() { return registry; }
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
            validateFingerprint();
            supervisor.start();
            startRenewer();
            startOutboxRelay();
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
        // Resolve target engine: null targetQueue = this engine; otherwise the
        // EngineManager-registered engine under that name.
        TaskEngine target = this;
        if (entry.targetQueue() != null) {
            var resolver = outboxTargetResolver;
            if (resolver == null) {
                log.error("outbox entry has targetQueue={} but no target resolver wired, dropping entryId={}",
                        entry.targetQueue(), entry.entryId());
                backend.taskOps().markOutboxSent(List.of(entry.entryId()));
                return;
            }
            try {
                target = resolver.apply(entry.targetQueue());
            } catch (RuntimeException unknown) {
                log.error("outbox target engine not found queue={}, dropping entryId={}",
                        entry.targetQueue(), entry.entryId());
                backend.taskOps().markOutboxSent(List.of(entry.entryId()));
                return;
            }
        }
        if (!(target instanceof EngineImpl targetImpl)) {
            log.error("outbox target is not a standard engine, dropping entryId={}", entry.entryId());
            backend.taskOps().markOutboxSent(List.of(entry.entryId()));
            return;
        }
        TaskType<Object, Object> type;
        try {
            type = (TaskType<Object, Object>) targetImpl.registry().get(entry.typeId());
        } catch (RuntimeException unknown) {
            // Poison entry (type not registered on target engine): drop to avoid a spin loop.
            log.error("outbox entry type not registered, dropping entryId={} type={}", entry.entryId(), entry.typeId());
            backend.taskOps().markOutboxSent(List.of(entry.entryId()));
            return;
        }
        var fork = target.fork(ForkOptions.defaults("outbox:" + entry.typeId()));
        var options = TaskOptions.builder()
                .idempotencyKey(entry.entryId())
                .tags(Map.of(
                        "outbox.entryId", entry.entryId(),
                        "outbox.sourceTaskId", entry.sourceTask().value(),
                        "outbox.sourceForkId", entry.sourceFork().value()))
                .build();
        fork.submit(type, entry.payload(), options);
        fork.seal();
        backend.taskOps().markOutboxSent(List.of(entry.entryId()));
    }

    @Override public void pause() { paused.set(true); }
    @Override public void resume() { paused.set(false); supervisor.evaluateDemand(); }
    @Override public boolean isPaused() { return paused.get(); }

    @Override public void retire() { supervisor.retire(); }

    @Override
    public DrainResult drain(Duration timeout) {
        paused.set(true);
        long deadline = System.nanoTime() + timeout.toNanos();
        BrokerStatus status = backend.broker().status();
        while (System.nanoTime() < deadline) {
            status = backend.broker().status();
            if (status.ready() == 0 && inFlight.get() == 0 && status.delayed() == 0) break;
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }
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

    boolean isDirectPayload() { return "local-direct".equals(codec.contentType()); }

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
                options.idempotencyKey(), options.priority(), deadline, options.tags(), Instant.now(), null, route);
    }
}
