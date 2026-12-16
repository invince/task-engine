package io.github.invince.taskengine.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.invince.taskengine.api.CancellationToken;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskState;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class OpenTelemetryLifecycleTest {

    /** Constant valid W3C traceparent (version 00, sampled). */
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private static TaskContext context(String traceparent) {
        return new TaskContext() {
            public TaskId taskId() { return TaskId.of("task-1"); }
            public ForkId forkId() { return ForkId.of("fork-1"); }
            public String typeId() { return "demo.type"; }
            public int attempt() { return 1; }
            public String traceparent() { return traceparent; }
            public Instant submittedAt() { return Instant.now(); }
            public Instant startedAt() { return Instant.now(); }
            public java.util.Optional<Instant> deadline() { return java.util.Optional.empty(); }
            public CancellationToken cancellation() { return new CancellationToken(); }
            public void heartbeat() {}
            public <R> Fork<R> forkDetached(ForkOptions options) { throw new UnsupportedOperationException(); }
            public Map<String, String> tags() { return Map.of(); }
        };
    }

    record Mocks(OpenTelemetry otel, Tracer tracer, SpanBuilder builder, Span span, Scope scope) {}

    private Mocks mocks() {
        OpenTelemetry otel = mock(OpenTelemetry.class);
        Tracer tracer = mock(Tracer.class);
        SpanBuilder builder = mock(SpanBuilder.class, org.mockito.Mockito.RETURNS_SELF);
        Span span = mock(Span.class);
        Scope scope = mock(Scope.class);
        when(otel.getTracer(anyString())).thenReturn(tracer);
        when(tracer.spanBuilder("task.execute")).thenReturn(builder);
        when(builder.startSpan()).thenReturn(span);
        when(span.makeCurrent()).thenReturn(scope);
        return new Mocks(otel, tracer, builder, span, scope);
    }

    @Test
    void spanIsParentedFromTraceparentAndEndedAfterExecute() {
        var m = mocks();
        var lifecycle = new OpenTelemetryLifecycle(m.otel());
        var ctx = context(TRACEPARENT);

        lifecycle.beforeExecute(ctx);
        // A real remote parent was extracted: not the root context.
        verify(m.builder()).setParent(argThat((Context c) -> c != null && c != Context.root()));

        lifecycle.afterExecute(ctx, new TaskOutcome(TaskId.of("task-1"), "demo.type", 1,
                TaskState.SUCCEEDED, null, Instant.now(), Instant.now()));
        verify(m.span()).end();
        verify(m.scope()).close();
    }

    @Test
    void noTraceparentStillStartsAndEndsASpan() {
        var m = mocks();
        var lifecycle = new OpenTelemetryLifecycle(m.otel());
        var ctx = context(null);

        lifecycle.beforeExecute(ctx);
        verify(m.builder()).setParent(Context.root());
        lifecycle.afterExecute(ctx, new TaskOutcome(TaskId.of("task-1"), "demo.type", 1,
                TaskState.SUCCEEDED, null, Instant.now(), Instant.now()));
        verify(m.span()).end();
    }

    @Test
    void failureOutcomeMarksTheSpanErrored() {
        var m = mocks();
        var lifecycle = new OpenTelemetryLifecycle(m.otel());
        var ctx = context(TRACEPARENT);
        lifecycle.beforeExecute(ctx);
        var boom = new IllegalStateException("boom");
        lifecycle.afterExecute(ctx, new TaskOutcome(TaskId.of("task-1"), "demo.type", 1,
                TaskState.FAILED, boom, Instant.now(), Instant.now()));
        verify(m.span()).recordException(boom);
        verify(m.span()).end();
    }

    @Test
    void afterExecuteWithoutBeforeExecuteIsANoOp() {
        var m = mocks();
        var lifecycle = new OpenTelemetryLifecycle(m.otel());
        lifecycle.afterExecute(context(null), new TaskOutcome(TaskId.of("task-x"), "t", 1,
                TaskState.SUCCEEDED, null, Instant.now(), Instant.now()));
        verify(m.span(), never()).end();
    }

    @Test
    void lifecycleBeanRegistersOnlyWhenOpenTelemetryIsPresent() {
        var runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TaskEngineAutoConfiguration.class))
                .withBean("demoType", io.github.invince.taskengine.api.TaskType.class,
                        () -> io.github.invince.taskengine.api.TaskType.of(
                                "demo.echo", String.class, String.class, (in, c) -> in))
                .withPropertyValues(
                        "taskengine.engines.orders.queue=orders",
                        "taskengine.engines.orders.backend=local",
                        "taskengine.engines.orders.spawn-mode=LAZY");
        runner.run(ctx -> assertThat(ctx).doesNotHaveBean(OpenTelemetryLifecycle.class));
        runner.withBean(OpenTelemetry.class, () -> mock(OpenTelemetry.class))
                .run(ctx -> assertThat(ctx).hasSingleBean(OpenTelemetryLifecycle.class));
    }
}
