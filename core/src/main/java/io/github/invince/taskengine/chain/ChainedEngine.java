package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.DrainResult;
import io.github.invince.taskengine.api.EngineStatus;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkStatus;
import io.github.invince.taskengine.api.JoinOptions;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.api.TaskHandle;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.engine.EngineImpl;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.WorkerKind;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Chain facade over per-stage engines (one task type per engine).
 * Stages are declared by {@link Builder#stage}; continuation edges are
 * carried by terminal hooks on the stage types (attached by
 * {@link Stage#decorate} for pre-built engines, or by the integrated
 * layer-declaration path), delivered by the source engine's outbox relay
 * to the bound target engine.
 *
 * <p>{@link #start} stamps a chain id that propagates through every
 * continuation entry; {@link #join} cascades stage by stage (wait stage,
 * then next) and {@link #cancel} stops production (pending entries purged)
 * then cancels recorded stage forks in order. The execution registry is
 * in-JVM: join/cancel work for chains driven from this process.
 */
public final class ChainedEngine implements TaskEngine {

    /** One settled stage fork inside a join result. */
    public record StageOutcome(String queue, ForkState state, List<Object> results) {}

    /** Cascade join outcome: per-stage outcomes in execution order. */
    public record ChainJoinResult(String chainId, boolean timedOut, List<StageOutcome> stages) {}

    private record StageFork(TaskEngine engine, ForkId forkId) {}

    private final Map<String, TaskEngine> stageEngines;
    private final Stage<?, ?> entryStage;
    private final Map<String, List<StageFork>> chains = new ConcurrentHashMap<>();

    private final List<TaskEngine> ownedEngines;

    private ChainedEngine(Map<String, TaskEngine> stageEngines, Stage<?, ?> entryStage) {
        this(stageEngines, entryStage, List.of());
    }

    private ChainedEngine(Map<String, TaskEngine> stageEngines, Stage<?, ?> entryStage,
                          List<TaskEngine> ownedEngines) {
        this.stageEngines = stageEngines;
        this.entryStage = entryStage;
        this.ownedEngines = ownedEngines;
        for (TaskEngine engine : stageEngines.values()) {
            if (engine instanceof EngineImpl impl) {
                impl.setOutboxDeliveryListener((entry, target, submitted) -> {
                    if (entry.chainId() != null) recordFork(entry.chainId(), target, submitted.forkId());
                });
            }
        }
    }

    /** Create a builder for the chain topology (stages + edges). */
    public static Builder builder() {
        return new Builder();
    }

    private TaskEngine engineFor(TaskType<?, ?> type) {
        var engine = stageEngines.get(type.id());
        if (engine == null) {
            throw new IllegalArgumentException("no chain stage registered for type: " + type.id());
        }
        return engine;
    }

    // ---- TaskEngine facade (a chained engine can itself serve as a stage engine) ----

    private final Map<ForkId, CompositeFork<?>> compositeForks = new ConcurrentHashMap<>();

    @Override
    public String name() {
        return "chained:" + entryStage.engine().name();
    }

    @Override
    public io.github.invince.taskengine.api.EngineConfig config() {
        return entryStage.engine().config();
    }

    @Override
    public <R> Fork<R> fork(ForkOptions options) {
        var fork = new CompositeFork<R>(options);
        compositeForks.put(fork.id(), fork);
        return fork;
    }

    /** Start all stage engines (deduplicated by identity). */
    @Override
    public void start() {
        stageEngines.values().stream().distinct().forEach(TaskEngine::start);
    }

    private java.util.List<TaskEngine> distinctEngines() {
        return stageEngines.values().stream().distinct().toList();
    }

    @Override
    public void pause() {
        distinctEngines().forEach(TaskEngine::pause);
    }

    @Override
    public void resume() {
        distinctEngines().forEach(TaskEngine::resume);
    }

    @Override
    public boolean isPaused() {
        return entryStage.engine().isPaused();
    }

    @Override
    public void retire() {
        distinctEngines().forEach(TaskEngine::retire);
    }

    @Override
    public DrainResult drain(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        long queued = 0, inFlight = 0, delayed = 0, open = 0;
        for (TaskEngine engine : distinctEngines()) {
            long remaining = Math.max(0, deadline - System.nanoTime());
            var r = engine.drain(Duration.ofNanos(remaining));
            queued += r.queued(); inFlight += r.inFlight(); delayed += r.delayed(); open += r.openForks();
        }
        return new DrainResult(queued, inFlight, delayed, open);
    }

    @Override
    public boolean awaitQuiescence(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        for (TaskEngine engine : distinctEngines()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || !engine.awaitQuiescence(Duration.ofNanos(remaining))) return false;
        }
        return true;
    }

    @Override
    public void requestWorker(WorkerKind kind) {
        throw new UnsupportedOperationException("requestWorker is per-engine; invoke it on the stage engine");
    }

    @Override
    public void stop() {
        distinctEngines().forEach(TaskEngine::stop);
    }

    @Override
    public EngineStatus status() {
        long ready = 0, inFlight = 0, delayed = 0, dead = 0, active = 0;
        boolean paused = false, retiring = false;
        for (TaskEngine engine : distinctEngines()) {
            var s = engine.status();
            ready += s.broker().ready(); inFlight += s.broker().inFlight();
            delayed += s.broker().delayed(); dead += s.broker().deadLetters();
            active += s.activeWorkers(); paused |= s.paused(); retiring |= s.retiring();
        }
        var entry = entryStage.engine();
        return new EngineStatus(name(), entry.config().queue(),
                new BrokerStatus(entry.config().queue(), ready, inFlight, delayed, dead),
                active, paused, retiring);
    }

    @Override
    public Optional<TaskType<?, ?>> soleType() {
        return Optional.of(entryStage.type());
    }

    @Override
    public boolean hasType(String typeId) {
        return stageEngines.containsKey(typeId);
    }

    @Override
    public Optional<TaskType<?, ?>> findType(String typeId) {
        var engine = stageEngines.get(typeId);
        return engine == null ? Optional.empty() : engine.findType(typeId);
    }

    @Override
    public void bindOutboxTarget(TaskEngine target) {
        distinctEngines().forEach(e -> e.bindOutboxTarget(target));
    }

    @Override
    public void bindChainTarget(String typeId, TaskEngine target) {
        distinctEngines().forEach(e -> e.bindChainTarget(typeId, target));
    }

    @Override
    public ForkSnapshot snapshotFork(ForkId forkId) {
        var fork = compositeForks.get(forkId);
        if (fork == null) {
            throw new IllegalArgumentException("unknown composite fork: " + forkId);
        }
        return fork.snapshot();
    }

    @Override
    public List<EncodedResult> forkResults(ForkId forkId) {
        var fork = compositeForks.get(forkId);
        if (fork == null) {
            throw new IllegalArgumentException("unknown composite fork: " + forkId);
        }
        return fork.results();
    }

    @Override
    public boolean cancelFork(ForkId forkId, String reason) {
        var fork = compositeForks.get(forkId);
        if (fork == null) return false;
        boolean any = false;
        for (Fork<?> underlying : fork.underlyingForks()) {
            try { any |= fork.ownerEngineOf(underlying).cancelFork(underlying.id(), reason); }
            catch (RuntimeException ignored) {}
        }
        return any;
    }

    @Override
    public List<OutboxEntry> pollOutboxEntries(int limit) {
        var all = new ArrayList<OutboxEntry>();
        for (TaskEngine engine : distinctEngines()) {
            all.addAll(engine.pollOutboxEntries(limit));
            if (all.size() >= limit) break;
        }
        return all.size() > limit ? List.copyOf(all.subList(0, limit)) : List.copyOf(all);
    }

    @Override
    public void discardOutboxEntries(java.util.Collection<String> entryIds) {
        distinctEngines().forEach(e -> e.discardOutboxEntries(entryIds));
    }

    /** Cross-stage fork: submits are routed per type to their stage forks; join aggregates all. */
    final class CompositeFork<R> implements Fork<R> {
        private final ForkId id = ForkId.random();
        private final Map<String, Fork<?>> forksByType = new LinkedHashMap<>();
        private final List<Fork<?>> creationOrder = new ArrayList<>();
        private final Map<Fork<?>, TaskEngine> forkEngines = new java.util.IdentityHashMap<>();

        CompositeFork(ForkOptions ignored) {}

        List<Fork<?>> underlyingForks() {
            synchronized (forksByType) {
                return List.copyOf(creationOrder);
            }
        }

        ForkSnapshot snapshot() {
            long submitted = 0, pending = 0, succeeded = 0, failed = 0, cancelled = 0, links = 0;
            long version = 0;
            ForkState state = ForkState.OPEN;
            boolean allDone = true, allSealedOrDone = true, anyCancelled = false, anyOpen = false;
            var tasks = new java.util.HashMap<io.github.invince.taskengine.model.TaskId, io.github.invince.taskengine.model.TaskRecord>();
            var children = new java.util.HashSet<ForkId>();
            java.time.Instant settledAt = null;
            for (Fork<?> underlying : underlyingForks()) {
                var snap = ((TaskEngine) ownerEngineOf(underlying)).snapshotFork(underlying.id());
                submitted += snap.submitted(); pending += snap.pending();
                succeeded += snap.succeeded(); failed += snap.failed(); cancelled += snap.cancelled();
                links += snap.links(); version = Math.max(version, snap.version());
                tasks.putAll(snap.tasks()); children.addAll(snap.children());
                if (snap.settledAt() != null && (settledAt == null || snap.settledAt().isAfter(settledAt))) {
                    settledAt = snap.settledAt();
                }
                switch (snap.state()) {
                    case DONE -> {}
                    case CANCELLED -> { anyCancelled = true; allDone = false; }
                    case EXPIRED -> { allDone = false; }
                    case SEALED -> { allDone = false; anyOpen = false; }
                    case OPEN -> { allDone = false; allSealedOrDone = false; anyOpen = true; }
                }
            }
            // Nested continuations still in flight keep the composite
            // non-terminal even when every directly-submitted fork has
            // settled: pending outbox entries in stage backends, plus
            // ready/in-flight work in deeper engines that do not own any
            // of this composite's forks (e.g. a sub-chain's inner stages).
            int nestedPending = 0;
            var ownerEngines = new java.util.HashSet<TaskEngine>(forkEngines.values());
            for (TaskEngine engine : distinctEngines()) {
                nestedPending += pollAllOutbox(engine).size();
                if (!ownerEngines.contains(engine)) {
                    var broker = engine.status().broker();
                    nestedPending += broker.ready() + broker.inFlight();
                }
            }
            pending += nestedPending;
            if (nestedPending > 0) allDone = false;
            if (underlyingForks().isEmpty()) {
                state = ForkState.OPEN;
            } else if (allDone) {
                state = ForkState.DONE;
            } else if (anyCancelled) {
                state = ForkState.CANCELLED;
            } else if (allSealedOrDone && !anyOpen) {
                state = ForkState.SEALED;
            } else {
                state = ForkState.OPEN;
            }
            return new ForkSnapshot(id, version, state, submitted, pending, succeeded, failed,
                    cancelled, links, submitted, 100_000, io.github.invince.taskengine.model.ResultMode.AGGREGATE,
                    java.time.Instant.now(), allDone || anyCancelled ? settledAt : null, null, tasks, children);
        }

        private TaskEngine ownerEngineOf(Fork<?> underlying) {
            var engine = forkEngines.get(underlying);
            if (engine == null) throw new IllegalStateException("unknown underlying fork: " + underlying.id());
            return engine;
        }

        List<EncodedResult> results() {
            var all = new ArrayList<EncodedResult>();
            for (Fork<?> underlying : underlyingForks()) {
                all.addAll(((TaskEngine) ownerEngineOf(underlying)).forkResults(underlying.id()));
            }
            return all;
        }

        @Override public ForkId id() { return id; }

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public <I, O extends R> TaskRef submit(TaskType<I, O> type, I input) {
            return submit(type, input, TaskOptions.defaults());
        }

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions options) {
            var engine = engineFor(type);
            Fork underlying;
            synchronized (forksByType) {
                underlying = forksByType.computeIfAbsent(type.id(), k -> {
                    var created = engine.fork(ForkOptions.defaults("chained:" + k));
                    creationOrder.add(created);
                    forkEngines.put(created, engine);
                    return created;
                });
            }
            var ref = underlying.submit(type, input, options);
            // Composite receipts carry the composite fork id (sequence is per underlying fork).
            return new TaskRef(ref.taskId(), id, ref.sequence(), ref.typeId(), ref.route());
        }

        @Override
        public <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> type, I input) {
            throw new UnsupportedOperationException("PER_TASK subscribe side is deferred to a later version");
        }

        @Override
        public void link(Fork<?> child) {
            throw new UnsupportedOperationException("structured link is an extension item");
        }

        @Override
        public void seal() {
            underlyingForks().forEach(Fork::seal);
        }

        @Override
        public JoinResult<R> join(Duration timeout) {
            return join(timeout, JoinOptions.defaults());
        }

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public JoinResult<R> join(Duration timeout, JoinOptions options) {
            long startedAt = System.nanoTime();
            long deadline = startedAt + timeout.toNanos();
            var results = new ArrayList<io.github.invince.taskengine.api.TaskResult<R>>();
            var failures = new ArrayList<io.github.invince.taskengine.api.TaskFailure>();
            var cancelled = new ArrayList<io.github.invince.taskengine.model.TaskId>();
            long pending = 0;
            boolean timedOut = false, expired = false;
            for (Fork<?> underlying : underlyingForks()) {
                long remaining = deadline - System.nanoTime();
                var joined = underlying.join(Duration.ofNanos(Math.max(0, remaining)), options);
                results.addAll((List) joined.results());
                failures.addAll(joined.failures());
                cancelled.addAll(joined.cancelled());
                pending += joined.pending();
                timedOut |= joined.state() == JoinState.TIMED_OUT;
                expired |= joined.state() == JoinState.EXPIRED;
            }
            JoinState state;
            if (timedOut) state = JoinState.TIMED_OUT;
            else if (expired) state = JoinState.EXPIRED;
            else if (!failures.isEmpty()) state = JoinState.COMPLETED_WITH_FAILURES;
            else if (results.isEmpty() && !cancelled.isEmpty()) state = JoinState.CANCELLED;
            else state = JoinState.COMPLETED;
            return new JoinResult<>(id, state, results, failures, cancelled, pending,
                    Duration.ofNanos(System.nanoTime() - startedAt));
        }

        @Override
        public ForkStatus status() {
            var snap = snapshot();
            return new ForkStatus(id, snap.state(), snap.submitted(), snap.pending(),
                    snap.succeeded(), snap.failed(), snap.cancelled(), snap.links());
        }

        @Override
        public void cancel() {
            underlyingForks().forEach(Fork::cancel);
        }

        @Override
        public void close() {
            seal();
        }
    }

    private void recordFork(String chainId, TaskEngine engine, ForkId forkId) {
        var list = chains.computeIfAbsent(chainId, k -> Collections.synchronizedList(new ArrayList<>()));
        synchronized (list) {
            for (StageFork existing : list) {
                if (existing.forkId().equals(forkId)) return;
            }
            list.add(new StageFork(engine, forkId));
        }
    }

    private List<StageFork> forksOf(String chainId) {
        var list = chains.get(chainId);
        if (list == null) return List.of();
        synchronized (list) {
            return List.copyOf(list);
        }
    }

    /** Submit the entry task to its stage engine; later stages continue automatically. */
    public <I, O> TaskRef dispatch(TaskType<I, O> type, I input) {
        return engineFor(type).dispatch(type, input);
    }

    /**
     * Start a joinable chain: generates the chain id, stamps it on the entry
     * task, and records the entry fork for join/cancel bookkeeping.
     */
    public <I, O> Chain start(TaskType<I, O> type, I input) {
        String chainId = UUID.randomUUID().toString();
        var engine = engineFor(type);
        Fork<O> fork = engine.fork(ForkOptions.defaults("chain:" + type.id()));
        var options = TaskOptions.builder().tags(Map.of("chain.id", chainId)).build();
        fork.submit(type, input, options);
        fork.seal();
        recordFork(chainId, engine, fork.id());
        return new Chain(this, chainId);
    }

    /**
     * Start the chain from its head: the first stage declared on the
     * builder is the entry stage, so only the input is needed. The input
     * type is validated against the entry stage's input type. (Start from
     * a mid-chain stage via {@link #start(TaskType, Object)}.)
     */
    @SuppressWarnings("unchecked")
    public <I> Chain start(I input) {
        Objects.requireNonNull(entryStage, "entryStage");
        if (!entryStage.type().inputType().isInstance(input)) {
            throw new IllegalArgumentException("chain entry input type mismatch: expected "
                    + entryStage.type().inputType().getSimpleName() + " but got "
                    + (input == null ? "null" : input.getClass().getSimpleName()));
        }
        return start((Stage<Object, Object>) entryStage, (Object) input);
    }

    private <I, O> Chain start(Stage<I, O> stage, I input) {
        Objects.requireNonNull(stage, "stage");
        var registered = engineFor(stage.type());
        if (registered != stage.engine()) {
            throw new IllegalArgumentException("stage engine does not match the registered engine for type: "
                    + stage.type().id());
        }
        return start(stage.type(), input);
    }

    /** Synchronous entry execution on its stage engine (continuation still async via outbox). */
    public <I, O> O call(TaskType<I, O> type, I input, Duration timeout) {
        return engineFor(type).call(type, input, timeout);
    }

    private boolean hasPendingChainEntries(String chainId) {
        return hasPendingChainEntries(stageEngines.values(), chainId);
    }

    /**
     * Polls with exponentially growing limits until the pending list is
     * exhausted: {@code pollOutboxEntries(limit)} only returns a prefix, so
     * a fixed window misses entries beyond it (join could then report the
     * chain complete while its continuation sits deeper in the outbox).
     */
    static boolean hasPendingChainEntries(Iterable<TaskEngine> engines, String chainId) {
        for (TaskEngine engine : engines) {
            if (!pollAllOutbox(engine).stream().anyMatch(e -> chainId.equals(e.chainId()))) continue;
            return true;
        }
        return false;
    }

    /** All currently pending outbox entries of an engine (exponential-limit drain). */
    static java.util.List<io.github.invince.taskengine.model.OutboxEntry> pollAllOutbox(TaskEngine engine) {
        int limit = 64;
        while (true) {
            var batch = engine.pollOutboxEntries(limit);
            if (batch.size() < limit) return batch;
            limit *= 2;
        }
    }

    private static boolean isTerminal(ForkState state) {
        return state == ForkState.DONE || state == ForkState.CANCELLED || state == ForkState.EXPIRED;
    }

    /**
     * Cascade join: wait stages in execution order until every recorded
     * stage fork is terminal and no pending continuation entries remain for
     * this chain, or the timeout elapses ({@code timedOut} in the result,
     * with the stages settled so far).
     */
    ChainJoinResult joinChain(String chainId, Duration timeout) {
        Objects.requireNonNull(chainId, "chainId");
        Objects.requireNonNull(timeout, "timeout");
        long deadline = System.nanoTime() + timeout.toNanos();
        List<StageOutcome> outcomes = new ArrayList<>();
        int index = 0;
        while (true) {
            var forks = forksOf(chainId);
            if (index < forks.size()) {
                var stage = forks.get(index);
                try {
                    var snap = stage.engine().snapshotFork(stage.forkId());
                    if (isTerminal(snap.state())) {
                        var values = stage.engine().forkResults(stage.forkId()).stream().map(r -> r.value()).toList();
                        outcomes.add(new StageOutcome(stage.engine().config().queue(),
                                snap.state(), values));
                        index++;
                        continue;
                    }
                } catch (RuntimeException notReady) {
                    // fork not visible yet / facade without snapshot support: keep waiting
                }
            } else if (!forks.isEmpty() && !hasPendingChainEntries(chainId)) {
                return new ChainJoinResult(chainId, false, List.copyOf(outcomes));
            }
            if (System.nanoTime() >= deadline) {
                return new ChainJoinResult(chainId, true, List.copyOf(outcomes));
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new ChainJoinResult(chainId, true, List.copyOf(outcomes));
            }
        }
    }

    <G> G gatherChain(String chainId, Duration timeout, Function<ChainJoinResult, G> gatherFn) {
        var result = joinChain(chainId, timeout);
        if (result.timedOut()) {
            throw new IllegalStateException("chain join timed out: " + chainId);
        }
        return gatherFn.apply(result);
    }

    /**
     * Cascade cancel: purge this chain's pending outbox entries (relay stops
     * producing downstream work), then cancel recorded stage forks in order.
     * Returns false when the chain id is unknown to this facade.
     */
    boolean cancelChain(String chainId) {
        var forks = forksOf(chainId);
        if (forks.isEmpty()) return false;
        var engines = new LinkedHashSet<TaskEngine>();
        forks.forEach(f -> engines.add(f.engine()));
        for (TaskEngine engine : engines) {
            for (int round = 0; round < 1000; round++) {
                var batch = engine.pollOutboxEntries(64);
                var ids = batch.stream()
                        .filter(e -> chainId.equals(e.chainId()))
                        .map(e -> e.entryId())
                        .toList();
                if (ids.isEmpty()) break;
                engine.discardOutboxEntries(ids);
            }
        }
        for (StageFork fork : forks) {
            try {
                fork.engine().cancelFork(fork.forkId(), "chain cancelled: " + chainId);
            } catch (RuntimeException ignored) {}
        }
        return true;
    }

    /** Close engines created by the integrated decl path; pre-built engines stay caller-owned. */
    @Override
    public void close() {
        for (int i = ownedEngines.size() - 1; i >= 0; i--) {
            try { ownedEngines.get(i).close(); } catch (RuntimeException ignored) {}
        }
    }

    public static final class Builder {
        private record EdgeBind(String fromTypeId, String toTypeId, TaskEngine target) {}

        private final Map<String, TaskEngine> stageEngines = new LinkedHashMap<>();
        private final List<EdgeBind> links = new ArrayList<>();
        private Stage<?, ?> entryStage;

        /** Register the engine serving {@code type} (one stage = one type = one engine). */
        private Builder stage(TaskType<?, ?> type, TaskEngine engine) {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(engine, "engine");
            var prev = stageEngines.putIfAbsent(type.id(), engine);
            if (prev != null) {
                throw new IllegalStateException("duplicate chain stage for type: " + type.id());
            }
            if (entryStage == null) {
                entryStage = new Stage<>(engine, type, List.of());
            }
            return this;
        }

        /**
         * Register a full {@link Stage} declaration: its engine/type plus
         * outgoing edges. At build time the source engine binds each edge's
         * next type to the edge's target engine (validated against the
         * target registry when it is a standard engine).
         */
        public Builder stage(Stage<?, ?> stage) {
            Objects.requireNonNull(stage, "stage");
            stage(stage.type(), stage.engine());
            for (NextEdge edge : stage.next()) {
                links.add(new EdgeBind(stage.type().id(), edge.nextType().id(), edge.target()));
            }
            return this;
        }

        // ---- integrated layer assembly (builder decorates + creates engines) ----

        private record Decl(LayerEntry<?, ?> entry, List<String> parentTypeIds) {}

        private EngineFactory engineFactory;
        private final List<Decl> decls = new ArrayList<>();
        private List<String> lastLayerTypeIds;

        /** Factory used to create stage engines from layer-entry configs (required for the decl path). */
        public Builder engineFactory(EngineFactory factory) {
            this.engineFactory = Objects.requireNonNull(factory, "factory");
            return this;
        }

        /** Declare the head (root) stage: no incoming mapper. Must be the first declaration. */
        public Builder stage(io.github.invince.taskengine.api.EngineConfig config,
                             TaskType<?, ?> type) {
            Objects.requireNonNull(config, "config");
            Objects.requireNonNull(type, "type");
            if (!decls.isEmpty()) {
                throw new IllegalStateException("head stage already declared; use stage(config, type, fromPrevious) "
                        + "for a single next layer or stage(List<LayerEntry>) for a parallel layer");
            }
            decls.add(new Decl(new LayerEntry<>(config, type, null), List.of()));
            lastLayerTypeIds = List.of(type.id());
            return this;
        }

        /**
         * Declare a single-stage next layer: {@code fromPrevious} maps the
         * previous layer's stage result into this stage's input (Iterable
         * result expands 1:N; when the previous layer is parallel, the
         * mapper is applied per previous-stage completion).
         */
        public Builder stage(io.github.invince.taskengine.api.EngineConfig config,
                             TaskType<?, ?> type,
                             java.util.function.Function<Object, ?> fromPrevious) {
            return stage(List.of(new LayerEntry<>(config, type, fromPrevious)));
        }

        /**
         * Declare a parallel next layer: each entry continues from every
         * stage of the previous layer via its own incoming mapper.
         */
        public Builder stage(List<LayerEntry<?, ?>> entries) {
            Objects.requireNonNull(entries, "entries");
            if (decls.isEmpty()) {
                throw new IllegalStateException("first layer must be declared via stage(config, type) (the head)");
            }
            if (entries.isEmpty()) {
                throw new IllegalStateException("layer needs at least one entry");
            }
            var layer = new ArrayList<String>();
            for (LayerEntry<?, ?> entry : entries) {
                Objects.requireNonNull(entry, "entry");
                if (entry.fromPrevious() == null) {
                    throw new IllegalStateException("non-root layer entries need an incoming mapper (fromPrevious): "
                            + entry.type().id());
                }
                decls.add(new Decl(entry, lastLayerTypeIds));
                layer.add(entry.type().id());
            }
            lastLayerTypeIds = List.copyOf(layer);
            return this;
        }

        /** Validate the topology, bind edges, and build the reusable chained engine. */
        public ChainedEngine build() {
            if (!decls.isEmpty()) {
                return buildFromDecls();
            }
            if (stageEngines.isEmpty()) {
                throw new IllegalStateException("chain needs at least one stage");
            }
            for (EdgeBind link : links) {
                var source = stageEngines.get(link.fromTypeId());
                var target = link.target();
                if (source == null || target == null) {
                    throw new IllegalStateException("chain link references unregistered stage: "
                            + link.fromTypeId() + " -> " + link.toTypeId());
                }
                if (target instanceof EngineImpl targetImpl
                        && !targetImpl.hasType(link.toTypeId())) {
                    throw new IllegalStateException("chain edge target type not registered on target engine: "
                            + link.toTypeId());
                }
                source.bindChainTarget(link.toTypeId(), target);
            }
            return new ChainedEngine(Map.copyOf(stageEngines), entryStage);
        }
        private ChainedEngine buildFromDecls() {
            if (engineFactory == null) {
                throw new IllegalStateException("decl assembly needs engineFactory(...)");
            }
            if (!stageEngines.isEmpty()) {
                throw new IllegalStateException("cannot mix decl assembly with pre-built stage engines");
            }
            var seen = new java.util.HashSet<String>();
            for (Decl d : decls) {
                if (!seen.add(d.entry().type().id())) {
                    throw new IllegalStateException("duplicate stage declaration for type: " + d.entry().type().id());
                }
            }
            // decorate: each parent type gains one continuation hook per child entry
            java.util.Map<String, java.util.List<TaskLifecycle>> hooksByType = new java.util.LinkedHashMap<>();
            for (Decl d : decls) {
                for (String parentTypeId : d.parentTypeIds()) {
                    hooksByType.computeIfAbsent(parentTypeId, k -> new ArrayList<>())
                            .add(ChainTypes.continuationHook(d.entry().type(), d.entry().fromPrevious()));
                }
            }
            Map<String, TaskEngine> engines = new LinkedHashMap<>();
            Map<String, TaskType<?, ?>> decoratedByType = new LinkedHashMap<>();
            var owned = new ArrayList<TaskEngine>();
            for (Decl d : decls) {
                var plain = d.entry().type();
                if (d.entry().engine() != null) {
                    // Pre-built engine (plain or nested ChainedEngine): used as-is.
                    // Its type must already carry any outgoing hooks (pre-decorated
                    // before creation); the builder only binds incoming edges to it.
                    decoratedByType.put(plain.id(), plain);
                    engines.put(plain.id(), d.entry().engine());
                    continue;
                }
                var extra = hooksByType.getOrDefault(plain.id(), List.of());
                TaskType<?, ?> decorated = extra.isEmpty() ? plain
                        : (TaskType<?, ?>) new TaskType(plain.id(), plain.inputType(), plain.resultType(),
                                plain.handler(), plain.retryPolicy(), plain.defaultTimeout(),
                                concatHooks(plain.lifecycle(), extra));
                decoratedByType.put(plain.id(), decorated);
                var registry = HandlerRegistry.of(decorated);
                var created = engineFactory.create(d.entry().config(), registry);
                engines.put(plain.id(), created);
                owned.add(created);
            }
            for (Decl d : decls) {
                for (String parentTypeId : d.parentTypeIds()) {
                    engines.get(parentTypeId).bindChainTarget(d.entry().type().id(), engines.get(d.entry().type().id()));
                }
            }
            var rootDecl = decls.get(0);
            var entry = new Stage<>(engines.get(rootDecl.entry().type().id()),
                    decoratedByType.get(rootDecl.entry().type().id()), List.of());
            return new ChainedEngine(Map.copyOf(engines), entry, List.copyOf(owned));
        }

        private static java.util.List<TaskLifecycle> concatHooks(
                java.util.List<TaskLifecycle> base, java.util.List<TaskLifecycle> extra) {
            var all = new ArrayList<>(base);
            all.addAll(extra);
            return all;
        }

    }
}
