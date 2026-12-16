package io.github.invince.taskengine.routing;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskDispatcher;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.EngineImpl;
import io.github.invince.taskengine.model.RouteDecision;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Submit-side router across several TaskEngines. Rules are evaluated in
 * registration order (first match wins), otherwise the mandatory fallback
 * engine takes the task. Every decision is persisted with the task
 * (Envelope.route / TaskRecord.route) and returned on the TaskRef, so the
 * ledger stays auditable after the fact.
 *
 * <p>{@link #fork} returns a {@link RoutedFork}: an aggregate batch handle
 * whose submits are routed individually and whose join merges the sub-forks
 * of every target engine (see {@link RoutedFork} for the semantics and the
 * explicitly un-promised boundaries).
 */
public final class RoutedEngine implements TaskDispatcher {
    private static final Logger log = LoggerFactory.getLogger(RoutedEngine.class);

    /** ruleId stamped on decisions that fell through to the fallback engine. */
    public static final String FALLBACK_RULE_ID = "fallback";

    private final List<RouteRule<?>> rules;
    private final TaskEngine fallback;

    private RoutedEngine(List<RouteRule<?>> rules, TaskEngine fallback) {
        this.rules = rules;
        this.fallback = fallback;
    }

    /** Create a builder; a fallback engine is mandatory (see {@link Builder#fallback}). */
    public static Builder builder() {
        return new Builder();
    }

    record Evaluated(RouteDecision decision, TaskEngine target) {}

    @SuppressWarnings("unchecked")
    <I, O> Evaluated evaluate(TaskType<I, O> type, I input, TaskOptions options) {
        Objects.requireNonNull(type, "type");
        for (RouteRule<?> raw : rules) {
            if (!raw.matchesType(type.id())) continue;
            RouteRule<I> rule = (RouteRule<I>) raw;
            if (rule.matches(input, options)) {
                var decision = new RouteDecision(rule.ruleId(), rule.target().config().queue(), Instant.now());
                log.debug("routed type={} rule={} target={}", type.id(), decision.ruleId(), decision.targetQueue());
                return new Evaluated(decision, rule.target());
            }
        }
        var decision = new RouteDecision(FALLBACK_RULE_ID, fallback.config().queue(), Instant.now());
        log.debug("routed type={} rule=fallback target={}", type.id(), decision.targetQueue());
        return new Evaluated(decision, fallback);
    }

    /** Aggregate batch handle across the routed engines (see {@link RoutedFork}). */
    public <R> RoutedFork<R> fork(ForkOptions options) {
        return new RoutedFork<>(this, options);
    }

    /** Aggregate batch handle with default options. */
    public <R> RoutedFork<R> fork(String name) {
        return fork(ForkOptions.defaults(name));
    }

    /** Evaluate routing without submitting anything. */
    public <I, O> RouteDecision explain(TaskType<I, O> type, I input) {
        return explain(type, input, TaskOptions.defaults());
    }

    /** Evaluate routing for one input without submitting anything. */
    public <I, O> RouteDecision explain(TaskType<I, O> type, I input, TaskOptions options) {
        return evaluate(type, input, optionsOf(options)).decision();
    }

    /** Submit one task to the routed engine (single-task fork on the target). */
    public <I, O> TaskRef dispatch(TaskType<I, O> type, I input) {
        return dispatch(type, input, TaskOptions.defaults());
    }

    /** Evaluate rules in registration order (first match wins, else fallback) and submit to the target engine. */
    public <I, O> TaskRef dispatch(TaskType<I, O> type, I input, TaskOptions options) {
        var ev = evaluate(type, input, optionsOf(options));
        Fork<O> fork = ev.target().fork(ForkOptions.defaults("routed:" + type.id()));
        TaskRef ref = submit(ev, fork, type, input, optionsOf(options));
        fork.seal();
        return ref;
    }

    /** Submit and wait for the single result from the routed target engine. */
    public <I, O> O call(TaskType<I, O> type, I input, Duration timeout) {
        return call(type, input, timeout, TaskOptions.defaults());
    }

    /** Route one task and wait for its single result on the target engine. */
    public <I, O> O call(TaskType<I, O> type, I input, Duration timeout, TaskOptions options) {
        var ev = evaluate(type, input, optionsOf(options));
        Fork<O> fork = ev.target().fork(ForkOptions.defaults("routed-call:" + type.id()));
        submit(ev, fork, type, input, optionsOf(options));
        fork.seal();
        var joined = fork.join(timeout).requireAllSucceeded();
        if (joined.results().size() != 1) {
            throw new IllegalStateException("routed call expected exactly one result, got " + joined.results().size());
        }
        return joined.results().get(0).value();
    }

    <I, O> TaskRef submit(Evaluated ev, Fork<O> fork, TaskType<I, O> type, I input, TaskOptions options) {
        if (ev.target() instanceof EngineImpl impl) {
            return impl.submitRouted(fork, type, input, options, ev.decision());
        }
        // Custom TaskEngine implementations get the decision on the receipt only;
        // ledger persistence requires the standard engine path above.
        log.warn("routed submit to custom TaskEngine {}: decision carried on TaskRef only", ev.target().name());
        TaskRef ref = fork.submit(type, input, options);
        return new TaskRef(ref.taskId(), ref.forkId(), ref.sequence(), ref.typeId(), ev.decision());
    }

    static TaskOptions optionsOf(TaskOptions options) {
        return options == null ? TaskOptions.defaults() : options;
    }

    public static final class Builder {
        private final List<RouteRule<?>> rules = new ArrayList<>();
        private TaskEngine fallback;
        private int seq;

        /** Add a rule with an explicit ruleId (unique across the router). */
        public <I, O> Builder route(String ruleId, TaskType<I, O> type,
                                    RoutePredicate<? super I> predicate, TaskEngine target) {
            rules.add(new RouteRule<>(ruleId, type, predicate, target));
            return this;
        }

        /** Add a rule with a generated ruleId ({@code <typeId>#<n>}). */
        public <I, O> Builder route(TaskType<I, O> type,
                                    RoutePredicate<? super I> predicate, TaskEngine target) {
            return route(type.id() + "#" + (++seq), type, predicate, target);
        }

        /** Mandatory fallback engine for inputs matching no rule. */
        public Builder fallback(TaskEngine target) {
            this.fallback = Objects.requireNonNull(target, "target");
            return this;
        }

        /** Validate (fallback present, unique rule ids) and build the router. */
        public RoutedEngine build() {
            if (fallback == null) {
                throw new IllegalStateException("fallback engine is required");
            }
            var seen = new HashSet<String>();
            for (RouteRule<?> rule : rules) {
                if (!seen.add(rule.ruleId())) {
                    throw new IllegalStateException("duplicate route ruleId: " + rule.ruleId());
                }
            }
            return new RoutedEngine(List.copyOf(rules), fallback);
        }
    }
}
