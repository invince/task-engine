package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.chain.ChainTypes;
import io.github.invince.taskengine.chain.NextEdge;
import io.github.invince.taskengine.chain.Stage;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Three minimal chain scenarios over integer pipelines (local stack).
 *
 * <p>Scenario 1 — single next engine, 1:1:
 * 5 -[engine1 x2]-> 10 -[engine2 +1]-> 11.
 *
 * <p>Scenario 2 — single next engine, 1:N expansion:
 * 5 -[engine1 x2]-> 10, mapper expands the single result into [9, 10, 11],
 * one engine2 task per element (x10 each) -&gt; [90, 100, 110]; the demo sums
 * the joined stage2 results (300).
 *
 * <p>Scenario 3 — multiple next engines:
 * 5 -[engine1 x2]-> 10; main edge expands [10, 20] to engine2 (x10 -&gt; [100, 200],
 * demo sums to 300); notify edge expands ["n:10"] to engine3 which records it.
 */
public final class ChainDemoApp {

    public static void main(String[] args) {
        int r1 = runSingleNext(System.out);
        int r2 = runExpandingSingleNext(System.out);
        int r3 = runMultiNext(System.out);
        if (r1 != 11 || r2 != 300 || r3 != 1310) System.exit(1);
    }

    private static EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private static TaskType<Integer, Integer> doubler(String id) {
        return TaskType.of(id, Integer.class, Integer.class, (n, ctx) -> n * 2);
    }

    /** Scenario 1: 5 -> engine1 x2 = 10 -> engine2 +1 = 11. Returns stage2 result (11). */
    static int runSingleNext(PrintStream out) {
        var stage1Plain = doubler("chain.s1.double");
        var stage2 = TaskType.of("chain.s1.plus1", Integer.class, Integer.class, (n, ctx) -> n + 1);

        var engine2 = LocalTaskEngines.local(config("chain-s1-e2"), HandlerRegistry.of(stage2));
        var edge = NextEdge.main(engine2, stage2, r -> r);
        var stage1 = ChainTypes.stage(stage1Plain, edge);
        var engine1 = LocalTaskEngines.local(config("chain-s1-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s1-e1", engine1)
                .engine("chain-s1-e2", engine2)
                .build()) {
            manager.startAll();
            var stage1Decl = new Stage<>(engine1, stage1, edge);
            var chained = ChainedEngine.builder()
                    .stage(stage1Decl)
                    .stage(new Stage<>(engine2, stage2))
                    .build();
            var started = chained.start(5);
            var joined = started.join(Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            int stage2Out = (Integer) joined.stages().get(1).results().get(0);
            out.println("s1: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out);
            return stage2Out;
        }
    }

    /** Scenario 2: 5 -> 10 -> mapper [9, 10, 11] -> three engine2 tasks (x10) -> demo sums join results to 300. */
    static int runExpandingSingleNext(PrintStream out) {
        var stage1Plain = doubler("chain.s2.double");
        var stage2 = TaskType.of("chain.s2.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);

        var engine2 = LocalTaskEngines.local(config("chain-s2-e2"), HandlerRegistry.of(stage2));
        var edge = NextEdge.main(engine2, stage2,
                r -> List.of((Integer) r - 1, r, (Integer) r + 1));
        var stage1 = ChainTypes.stage(stage1Plain, edge);
        var engine1 = LocalTaskEngines.local(config("chain-s2-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s2-e1", engine1)
                .engine("chain-s2-e2", engine2)
                .build()) {
            manager.startAll();
            var stage1Decl = new Stage<>(engine1, stage1, edge);
            var chained = ChainedEngine.builder()
                    .stage(stage1Decl)
                    .stage(new Stage<>(engine2, stage2))
                    .build();
            var started = chained.start(5);
            var joined = started.join(Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            var stage2Out = joined.stages().stream()
                    .filter(s -> s.queue().equals("chain-s2-e2"))
                    .flatMap(s -> s.results().stream())
                    .map(v -> (Integer) v).sorted().toList();
            int sum = stage2Out.stream().mapToInt(Integer::intValue).sum();
            out.println("s2: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out + " sum=" + sum);
            return sum;
        }
    }

    /** Scenario 3: 5 -> 10 -> edge A [10, 20] to engine2 (x10) and edge B [10] to engine3 (+1000); returns combined sum (1310). */
    static int runMultiNext(PrintStream out) {
        var stage1Plain = doubler("chain.s3.double");
        var stage2 = TaskType.of("chain.s3.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);
        var stage3 = TaskType.of("chain.s3.plus1000", Integer.class, Integer.class, (n, ctx) -> n + 1000);

        var engine2 = LocalTaskEngines.local(config("chain-s3-e2"), HandlerRegistry.of(stage2));
        var engine3 = LocalTaskEngines.local(config("chain-s3-e3"), HandlerRegistry.of(stage3));
        var mainEdge = NextEdge.main(engine2, stage2, r -> List.of(r, (Integer) r * 2));
        var secondEdge = NextEdge.main(engine3, stage3, r -> List.of(r));
        var stage1 = ChainTypes.stage(stage1Plain, List.of(mainEdge, secondEdge));
        var engine1 = LocalTaskEngines.local(config("chain-s3-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s3-e1", engine1)
                .engine("chain-s3-e2", engine2)
                .engine("chain-s3-e3", engine3)
                .build()) {
            manager.startAll();
            var stage1Decl = new Stage<>(engine1, stage1, mainEdge, secondEdge);
            var chained = ChainedEngine.builder()
                    .stage(stage1Decl)
                    .stage(new Stage<>(engine2, stage2))
                    .stage(new Stage<>(engine3, stage3))
                    .build();
            var started = chained.start(5);
            var joined = started.join(Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            var stage2Out = joined.stages().stream()
                    .filter(s -> s.queue().equals("chain-s3-e2"))
                    .flatMap(s -> s.results().stream())
                    .map(v -> (Integer) v).sorted().toList();
            var stage3Out = joined.stages().stream()
                    .filter(s -> s.queue().equals("chain-s3-e3"))
                    .flatMap(s -> s.results().stream())
                    .map(v -> (Integer) v).sorted().toList();
            int sum = stage2Out.stream().mapToInt(Integer::intValue).sum()
                    + stage3Out.stream().mapToInt(Integer::intValue).sum();
            out.println("s3: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out
                    + " stage3=" + stage3Out + " sum=" + sum);
            return sum;
        }
    }
}
