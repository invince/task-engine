package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.monitor.jdbc.JdbcMonitorBackendOps;
import io.github.invince.taskengine.monitor.local.InMemoryMonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

/**
 * Integration: real local engine + aggregated monitor backend.
 * Success, retry-then-success and dead-letter paths must land in both
 * in-memory and JDBC stores with identical aggregates.
 */
class MonitorIntegrationTest {

    private TaskEngine engine(String queue, MonitorBackendOps ops, TaskType<String, String> type) {
        var config = EngineConfig.builder()
                .queue(queue).role(Role.FULL).spawnMode(SpawnMode.LAZY).concurrency(2)
                .claimTimeout(Duration.ofMillis(100)).visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(10))
                .defaultRetry(RetryPolicy.fixed(2, Duration.ofMillis(20)))
                .build();
        return LocalTaskEngines.local(config, HandlerRegistry.of(type), new LocalWorkerBackendOps(), List.of(), ops);
    }

    private void runScenario(MonitorBackendOps ops, String queue, String label) {
        AtomicInteger flakyCalls = new AtomicInteger();
        var type = TaskType.of("monitor.it", String.class, String.class, (in, ctx) -> {
            if (in.equals("flaky") && flakyCalls.incrementAndGet() == 1) {
                throw new RetryableTaskException("try again");
            }
            if (in.equals("bad")) {
                throw new IllegalStateException("fatal");
            }
            return "ok:" + in;
        });
        var engine = engine(queue, ops, type);
        engine.start();
        try {
            var fork = engine.fork(ForkOptions.defaults("monitor-it-" + label));
            fork.submit(type, "good");
            fork.submit(type, "flaky");
            fork.submit(type, "bad");
            fork.seal();
            // WAIT_ALL: the default FAIL_FAST join returns as soon as the
            // fatal task dead-letters, before the flaky task's retry settles.
            var joined = fork.join(Duration.ofSeconds(30),
                    new io.github.invince.taskengine.api.JoinOptions(
                            io.github.invince.taskengine.api.JoinOptions.FailureMode.WAIT_ALL, true, false, false));
            assertEquals(2, joined.results().size(), label + " joined=" + joined
                    + " flakyCalls=" + flakyCalls.get() + " forkStatus=" + fork.status());
            assertEquals(1, joined.failures().size(), label);

            var snap = ops.snapshot(queue, null);
            assertEquals(3, snap.count("monitor.it", MonitorEventKind.SUBMITTED), label);
            assertEquals(2, snap.count("monitor.it", MonitorEventKind.SUCCEEDED), label);
            assertEquals(2, snap.count("monitor.it", MonitorEventKind.RETRIED), label); // flaky once + bad once (non-fatal errors retry by default)
            assertEquals(1, snap.count("monitor.it", MonitorEventKind.DEAD_LETTERED), label);
            assertEquals(3, snap.terminalCount(), label);
            assertEquals(1, snap.errorCount(), label);
            assertTrue(snap.maxDurationNanos() >= 0, label);

            var dead = ops.list(new MonitorQuery(queue, "monitor.it", MonitorEventKind.DEAD_LETTERED, null, 10));
            assertEquals(1, dead.size(), label);
            assertEquals("IllegalStateException", dead.get(0).errorType(), label);

            // Dedupe: re-recording the same terminal event must not double-count.
            ops.record(dead.get(0));
            assertEquals(1, ops.snapshot(queue, null).count("monitor.it", MonitorEventKind.DEAD_LETTERED), label);
        } finally {
            engine.close();
        }
    }

    @Test
    void inMemoryMonitorEndToEnd() {
        runScenario(new InMemoryMonitorBackendOps(), "monitor-it-mem", "inmemory");
    }

    @Test
    void jdbcMonitorEndToEnd() {
        var ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:monitorit" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        var ops = new JdbcMonitorBackendOps(ds);
        ops.createSchema();
        runScenario(ops, "monitor-it-jdbc", "jdbc");
    }
}
