package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.engine.EngineImpl;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkState;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Chain facade over per-stage engines (one task type per engine).
 * Stages are declared by {@link Builder#stage}; continuation edges are
 * declared by {@link Builder#then} and carried by
 * {@link ChainTypes#continuesTo} hooks on the stage types, delivered by the
 * source engine's outbox relay to the bound target engine.
 *
 * <p>{@link #start} stamps a chain id that propagates through every
 * continuation entry; {@link #join} cascades stage by stage (wait stage,
 * then next) and {@link #cancel} stops production (pending entries purged)
 * then cancels recorded stage forks in order. The execution registry is
 * in-JVM: join/cancel work for chains driven from this process.
 */
public final class ChainedEngine implements AutoCloseable {

    /** One settled stage fork inside a join result. */
    public record StageOutcome(String queue, ForkId forkId, ForkState state,
                               List<Object> results, long failed) {}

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
        TaskRef ref = fork.submit(type, input, options);
        fork.seal();
        recordFork(chainId, engine, fork.id());
        return new Chain(this, chainId, ref);
    }

    /**
     * Start a joinable chain from a declared stage: the stage carries both
     * its engine and its (decorated) type, so no separate type argument —
     * and no ambiguity about which registration the caller meant.
     */
    /**
     * Start the chain from its head: the first stage declared on the
     * builder is the entry stage, so only the input is needed. (Use the
     * Stage overload to start from a mid-chain stage.) The input type is
     * validated against the entry stage's input type.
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

    public <I, O> Chain start(Stage<I, O> stage, I input) {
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
        for (TaskEngine engine : stageEngines.values()) {
            if (engine instanceof EngineImpl impl) {
                for (var entry : impl.pollOutboxEntries(64)) {
                    if (chainId.equals(entry.chainId())) return true;
                }
            }
        }
        return false;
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
                if (stage.engine() instanceof EngineImpl impl) {
                    var snap = impl.snapshotFork(stage.forkId());
                    if (isTerminal(snap.state())) {
                        var values = impl.forkResults(stage.forkId()).stream().map(r -> r.value()).toList();
                        outcomes.add(new StageOutcome(impl.config().queue(), stage.forkId(),
                                snap.state(), values, snap.failed()));
                        index++;
                        continue;
                    }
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
            if (engine instanceof EngineImpl impl) {
                for (int round = 0; round < 1000; round++) {
                    var batch = impl.pollOutboxEntries(64);
                    var ids = batch.stream()
                            .filter(e -> chainId.equals(e.chainId()))
                            .map(e -> e.entryId())
                            .toList();
                    if (ids.isEmpty()) break;
                    impl.discardOutboxEntries(ids);
                }
            }
        }
        for (StageFork fork : forks) {
            if (fork.engine() instanceof EngineImpl impl) {
                impl.cancelFork(fork.forkId(), "chain cancelled: " + chainId);
            }
        }
        return true;
    }

    /** Stage engines by type id (only engines created via the decl path are owned/closable). */
    public Map<String, TaskEngine> engines() {
        return stageEngines;
    }

    /** Start all stage engines (deduplicated by identity). */
    public void startAll() {
        stageEngines.values().stream().distinct().forEach(TaskEngine::start);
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
        public Builder stage(TaskType<?, ?> type, TaskEngine engine) {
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
         * Declare a continuation edge {@code from -> to}: at build time the
         * source stage engine binds {@code to} as its outbox delivery target,
         * so the continuation hook's entry lands on the target stage engine.
         * Both types must already be registered via {@link #stage}.
         * Named {@code then} (not link): links are reserved for parent-child
         * tree attachment; chain edges are sequential continuations.
         */
        public Builder then(TaskType<?, ?> from, TaskType<?, ?> to) {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
            links.add(new EdgeBind(from.id(), to.id(), null));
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

        // ---- integrated decl assembly (builder decorates + creates engines) ----

        private record Decl(StageDecl<?, ?> decl, String parentTypeId) {}

        private EngineFactory engineFactory;
        private final List<Decl> decls = new ArrayList<>();
        private String lastSingleTypeId;
        private boolean lastWasParallel;

        /** Factory used to create stage engines from decl configs (required for the decl path). */
        public Builder engineFactory(EngineFactory factory) {
            this.engineFactory = Objects.requireNonNull(factory, "factory");
            return this;
        }

        /**
         * Declare a stage by config+plain type. First declaration is the root
         * (no incoming mapper); later declarations continue sequentially from
         * the previous single stage and must carry an incoming mapper.
         */
        public Builder stage(StageDecl<?, ?> decl) {
            Objects.requireNonNull(decl, "decl");
            if (decls.isEmpty()) {
                if (decl.fromPrevious() != null) {
                    throw new IllegalStateException("first stage declaration must be the root (no incoming mapper)");
                }
                decls.add(new Decl(decl, null));
                lastSingleTypeId = decl.type().id();
                lastWasParallel = false;
            } else {
                if (lastWasParallel) {
                    throw new IllegalStateException("previous layer is parallel; use then(parent, child) to continue from a specific stage");
                }
                if (decl.fromPrevious() == null) {
                    throw new IllegalStateException("non-root stage declaration needs an incoming mapper (fromPrevious)");
                }
                decls.add(new Decl(decl, lastSingleTypeId));
                lastSingleTypeId = decl.type().id();
            }
            return this;
        }

        /**
         * Attach parallel child stages to the most recent single stage:
         * each child carries its own incoming mapper from that parent.
         */
        public Builder and(StageDecl<?, ?>... children) {
            Objects.requireNonNull(children, "children");
            if (decls.isEmpty() || lastWasParallel) {
                throw new IllegalStateException("and() requires a preceding single stage");
            }
            if (children.length == 0) {
                throw new IllegalStateException("and() needs at least one child stage");
            }
            for (StageDecl<?, ?> child : children) {
                Objects.requireNonNull(child, "child");
                if (child.fromPrevious() == null) {
                    throw new IllegalStateException("parallel child stage needs an incoming mapper (fromPrevious)");
                }
                decls.add(new Decl(child, lastSingleTypeId));
            }
            lastSingleTypeId = null;
            lastWasParallel = true;
            return this;
        }

        /** Attach {@code child} explicitly after {@code parent} (e.g. continuation from one branch). */
        public Builder then(StageDecl<?, ?> parent, StageDecl<?, ?> child) {
            Objects.requireNonNull(parent, "parent");
            Objects.requireNonNull(child, "child");
            if (decls.stream().noneMatch(d -> d.decl().type().id().equals(parent.type().id()))) {
                throw new IllegalStateException("then() parent stage not declared: " + parent.type().id());
            }
            if (child.fromPrevious() == null) {
                throw new IllegalStateException("child stage declaration needs an incoming mapper (fromPrevious)");
            }
            decls.add(new Decl(child, parent.type().id()));
            lastSingleTypeId = child.type().id();
            lastWasParallel = false;
            return this;
        }

        public ChainedEngine build() {
            if (!decls.isEmpty()) {
                return buildFromDecls();
            }
            if (stageEngines.isEmpty()) {
                throw new IllegalStateException("chain needs at least one stage");
            }
            for (EdgeBind link : links) {
                var source = stageEngines.get(link.fromTypeId());
                var target = link.target() != null ? link.target() : stageEngines.get(link.toTypeId());
                if (source == null || target == null) {
                    throw new IllegalStateException("chain link references unregistered stage: "
                            + link.fromTypeId() + " -> " + link.toTypeId());
                }
                if (target instanceof EngineImpl targetImpl
                        && !targetImpl.hasType(link.toTypeId())) {
                    throw new IllegalStateException("chain edge target type not registered on target engine: "
                            + link.toTypeId());
                }
                source.bindOutboxTarget(link.toTypeId(), target);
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
                if (!seen.add(d.decl().type().id())) {
                    throw new IllegalStateException("duplicate stage declaration for type: " + d.decl().type().id());
                }
            }
            java.util.Map<String, java.util.List<TaskLifecycle>> hooksByType = new java.util.LinkedHashMap<>();
            for (Decl d : decls) {
                if (d.parentTypeId() != null) {
                    hooksByType.computeIfAbsent(d.parentTypeId(), k -> new ArrayList<>())
                            .add(ChainTypes.continuationHook(d.decl().type(), d.decl().fromPrevious()));
                }
            }
            Map<String, TaskEngine> engines = new LinkedHashMap<>();
            Map<String, TaskType<?, ?>> decoratedByType = new LinkedHashMap<>();
            for (Decl d : decls) {
                var plain = d.decl().type();
                var extra = hooksByType.getOrDefault(plain.id(), List.of());
                TaskType<?, ?> decorated = extra.isEmpty() ? plain
                        : (TaskType<?, ?>) new TaskType(plain.id(), plain.inputType(), plain.resultType(),
                                plain.handler(), plain.retryPolicy(), plain.defaultTimeout(),
                                concatHooks(plain.lifecycle(), extra));
                decoratedByType.put(plain.id(), decorated);
                var registry = HandlerRegistry.of(decorated);
                engines.put(plain.id(), engineFactory.create(d.decl().config(), registry));
            }
            for (Decl d : decls) {
                if (d.parentTypeId() != null) {
                    engines.get(d.parentTypeId()).bindOutboxTarget(d.decl().type().id(), engines.get(d.decl().type().id()));
                }
            }
            var rootDecl = decls.get(0);
            var entry = new Stage<>(engines.get(rootDecl.decl().type().id()),
                    decoratedByType.get(rootDecl.decl().type().id()), List.of());
            return new ChainedEngine(Map.copyOf(engines), entry, List.copyOf(engines.values()));
        }

        private static java.util.List<TaskLifecycle> concatHooks(
                java.util.List<TaskLifecycle> base, java.util.List<TaskLifecycle> extra) {
            var all = new ArrayList<>(base);
            all.addAll(extra);
            return all;
        }

    }
}
