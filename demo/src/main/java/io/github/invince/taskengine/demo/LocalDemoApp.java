package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;

/**
 * Minimal demo of the local stack (local task backend + local worker backend).
 *
 * <p>Input: make a fork, submit the integers 1..5.
 * Each task is handled by doubling its input; the handler result is the doubled value.
 *
 * <p>Expected output:
 * <pre>
 * inputs=[1, 2, 3, 4, 5] doubled=[2, 4, 6, 8, 10] sum=30
 * DEMO OK
 * </pre>
 */
public final class LocalDemoApp {

    static final TaskType<Integer, Integer> DOUBLE =
            TaskType.of("demo.double", Integer.class, Integer.class, (n, ctx) -> n * 2);

    public static void main(String[] args) {
        if (runDemo(System.out) != 30) System.exit(1);
    }

    /** Runs the demo and returns the sum of all doubled results (30 for the fixed input). */
    static int runDemo(PrintStream out) {
        EngineConfig config = EngineConfig.builder()
                .queue("demo-orders")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(4)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();

        List<Integer> inputs = List.of(1, 2, 3, 4, 5);
        try (TaskEngine engine = LocalTaskEngines.local(config, HandlerRegistry.of(DOUBLE))) {
            engine.start();
            Fork<Integer> fork = engine.fork(ForkOptions.defaults("demo-batch"));
            for (int n : inputs) fork.submit(DOUBLE, n);
            fork.seal();

            JoinResult<Integer> joined = fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
            List<Integer> doubled = joined.results().stream().map(r -> r.value()).toList();
            int sum = doubled.stream().mapToInt(Integer::intValue).sum();
            out.println("inputs=" + inputs + " doubled=" + doubled + " sum=" + sum);
            out.println("DEMO OK");
            return sum;
        }
    }
}
