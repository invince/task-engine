package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Worker-side OpenTelemetry adapter: one {@code task.execute} consumer span per
 * attempt, parented to the producer's W3C {@code traceparent} (carried in the
 * envelope when the producer set {@code TaskOptions.traceparent}). The span is
 * made current for the handler and ended in {@link #afterExecute}.
 *
 * <p>Observational only: like every hook its failures are isolated by the
 * runtime (the lifecycle chain), so a broken exporter never fails a task.
 */
public final class OpenTelemetryLifecycle implements TaskLifecycle {
    private static final TextMapGetter<Map<String, String>> MAP_GETTER =
            new TextMapGetter<>() {
                @Override public Iterable<String> keys(Map<String, String> carrier) { return carrier.keySet(); }
                @Override public String get(Map<String, String> carrier, String key) {
                    return carrier == null ? null : carrier.get(key);
                }
            };

    private final Tracer tracer;
    private final Map<String, Span> spans = new ConcurrentHashMap<>();
    private final Map<String, Scope> scopes = new ConcurrentHashMap<>();

    public OpenTelemetryLifecycle(OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer("io.github.invince.taskengine");
    }

    private static String key(TaskContext ctx) { return ctx.taskId().value() + "/" + ctx.attempt(); }

    @Override
    public void beforeExecute(TaskContext ctx) {
        String traceparent = ctx.traceparent();
        Context parent = traceparent == null || traceparent.isBlank()
                ? Context.root()
                : W3CTraceContextPropagator.getInstance()
                        .extract(Context.root(), Map.of("traceparent", traceparent), MAP_GETTER);
        Span span = tracer.spanBuilder("task.execute")
                .setParent(parent)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute("messaging.system", "taskengine")
                .setAttribute("messaging.message.id", ctx.taskId().value())
                .setAttribute("taskengine.fork.id", ctx.forkId().value())
                .setAttribute("taskengine.type", ctx.typeId())
                .setAttribute("taskengine.attempt", ctx.attempt())
                .startSpan();
        spans.put(key(ctx), span);
        scopes.put(key(ctx), span.makeCurrent());
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        String key = key(ctx);
        Scope scope = scopes.remove(key);
        if (scope != null) scope.close();
        Span span = spans.remove(key);
        if (span == null) return;
        try {
            if (outcome != null && outcome.error() != null) {
                span.setStatus(StatusCode.ERROR, String.valueOf(outcome.error()));
                span.recordException(outcome.error());
            }
            if (outcome != null && outcome.state() != null) {
                span.setAttribute("taskengine.outcome", outcome.state().name());
            }
        } finally {
            span.end();
        }
    }
}
