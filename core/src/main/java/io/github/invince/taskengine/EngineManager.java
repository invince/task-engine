package io.github.invince.taskengine;

import java.util.Collections;
import io.github.invince.taskengine.api.EngineStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Multi-engine orchestration layer (in-process, not a global singleton):
 * lifecycle fan-out, quiescence aggregation, ecosystem status, shared resources.
 * The Spring starter exposes it as a singleton bean; the core class itself is framework-free.
 */
public final class EngineManager implements AutoCloseable {
    private final Map<String, TaskEngine> engines = new ConcurrentHashMap<>();
    private final List<AutoCloseable> sharedResources = new ArrayList<>();
    private final boolean exitWhenQuiesced;
    private final Runnable exitHandler;

    private EngineManager(Builder b) {
        this.exitWhenQuiesced = b.exitWhenQuiesced;
        this.exitHandler = b.exitHandler;
        b.engines.forEach(this::register);
        sharedResources.addAll(b.sharedResources);
    }

    /** Create a builder for assembling the multi-engine manager. */
    public static Builder builder() { return new Builder(); }

    private volatile boolean startedAll;

    /**
     * Register an engine under a unique name. Returns this manager for chaining.
     */
    public EngineManager register(String name, TaskEngine engine) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(engine, "engine");
        TaskEngine prev = engines.putIfAbsent(name, engine);
        if (prev != null) throw new IllegalArgumentException("duplicate engine name: " + name);
        if (startedAll) engine.start();
        return this;
    }

    /** Look up a registered engine by name; throws when unknown. */
    public TaskEngine engine(String name) {
        TaskEngine e = engines.get(name);
        if (e == null) throw new IllegalArgumentException("unknown engine: " + name);
        return e;
    }

    /** Snapshot of all registered engines by name. */
    public Map<String, TaskEngine> engines() { return Map.copyOf(engines); }

    /** Start every registered engine; engines registered afterwards start immediately. */
    public void startAll() { startedAll = true; engines.values().forEach(TaskEngine::start); }

    /** Waits until every registered engine reports quiescence or the timeout elapses. */
    public boolean awaitQuiescence(Duration timeout) {
        Instant deadline = Instant.now().plus(timeout);
        for (TaskEngine e : engines.values()) {
            Duration remaining = Duration.between(Instant.now(), deadline);
            if (remaining.isNegative() || remaining.isZero()) remaining = Duration.ZERO;
            if (!e.awaitQuiescence(remaining)) return false;
        }
        return true;
    }

    /**
     * Blocks until all engines quiesce (or timeout), then closes everything.
     * Used by process-style entries: when exitWhenQuiesced is set and quiescence
     * completes, the configured exit handler runs.
     */
    public boolean runUntilQuiesced(Duration timeout) {
        boolean ok = awaitQuiescence(timeout);
        if (ok && exitWhenQuiesced && exitHandler != null) {
            close();
            exitHandler.run();
        }
        return ok;
    }

    /** Per-engine statuses in registration order. */
    public List<EngineStatus> status() {
        return engines.values().stream().map(TaskEngine::status).toList();
    }

    /** Aggregate counts across the ecosystem. */
    public EcosystemStatus ecosystemStatus() {
        long ready = 0, inFlight = 0, delayed = 0, dead = 0, workers = 0;
        for (EngineStatus s : engines.values().stream().map(TaskEngine::status).toList()) {
            ready += s.broker().ready();
            inFlight += s.broker().inFlight();
            delayed += s.broker().delayed();
            dead += s.broker().deadLetters();
            workers += s.activeWorkers();
        }
        return new EcosystemStatus(engines.size(), ready, inFlight, delayed, dead, workers);
    }

    /** Closes engines in reverse registration order, then shared resources. Idempotent. */
    @Override
    public void close() {
        RuntimeException failure = null;
        List<TaskEngine> reversed = new ArrayList<>(engines.values());
        Collections.reverse(reversed);
        for (TaskEngine e : reversed) {
            try { e.close(); } catch (RuntimeException ex) { if (failure == null) failure = ex; }
        }
        for (int i = sharedResources.size() - 1; i >= 0; i--) {
            try { sharedResources.get(i).close(); }
            catch (Exception ex) { if (failure == null) failure = new RuntimeException(ex); }
        }
        engines.clear();
        if (failure != null) throw failure;
    }

    /** Aggregate ecosystem counters across all registered engines. */
    public record EcosystemStatus(
            int engineCount, long ready, long inFlight, long delayed, long deadLetters, long activeWorkers) {}

    public static final class Builder {
        private final Map<String, TaskEngine> engines = new LinkedHashMap<>();
        private final List<AutoCloseable> sharedResources = new ArrayList<>();
        private boolean exitWhenQuiesced;
        private Runnable exitHandler;

        /** Register an engine under a unique name (duplicate names fail at build). */
        public Builder engine(String name, TaskEngine engine) {
            engines.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(engine, "engine"));
            return this;
        }

        /** Register a shared resource (e.g. a connection pool) closed last by {@link #close()}. */
        public Builder sharedResource(AutoCloseable resource) {
            sharedResources.add(Objects.requireNonNull(resource, "resource"));
            return this;
        }

        /** When true, {@link EngineManager#runUntilQuiesced} closes the manager and runs the exit handler on success. */
        public Builder exitWhenQuiesced(boolean v) { this.exitWhenQuiesced = v; return this; }

        /** Invoked after successful quiescence and close when exitWhenQuiesced is on (e.g. graceful JVM exit). */
        public Builder exitHandler(Runnable handler) { this.exitHandler = handler; return this; }

        public EngineManager build() { return new EngineManager(this); }
    }
}
