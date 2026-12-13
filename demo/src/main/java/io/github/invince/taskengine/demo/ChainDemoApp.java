package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.chain.LayerEntry;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;

/**
 * Three minimal chain scenarios over integer pipelines (local stack), all
 * declared layer by layer on the integrated builder: {@code stage(...)}
 * adds the head or a single next layer, {@code stage(List<LayerEntry>)}
 * adds a parallel layer. The builder decorates types, creates the stage
 * engines via the factory, and binds the edges.
 *
 * <p>Scenario 1 — single next layer, 1:1:
 * 5 -[engine1 x2]-> 10 -[engine2 +1]-> 11.
 *
 * <p>Scenario 2 — single next layer, 1:N expansion:
 * 5 -[engine1 x2]-> 10, mapper expands the single result into [9, 10, 11],
 * one engine2 task per element (x10 each) -&gt; [90, 100, 110]; the demo sums
 * the joined stage2 results (300).
 *
 * <p>Scenario 3 — parallel next layer (two engines):
 * 5 -[engine1 x2]-> 10; layer entry A expands [10, 20] to engine2
 * (x10 -&gt; [100, 200]); entry B expands [10] to engine3 (+1000 -&gt; [1010]);
 * the demo sums both layer results (1310).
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
        var stage1 = doubler("chain.s1.double");
        var stage2 = TaskType.of("chain.s1.plus1", Integer.class, Integer.class, (n, ctx) -> n + 1);

        var chained = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("chain-s1-e1"), stage1)
                .stage(config("chain-s1-e2"), stage2, r -> r)
                .build();

        try (chained) {
            chained.startAll();
            var started = chained.start(5);
            var joined = started.join(Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            int stage2Out = (Integer) joined.stages().get(1).results().get(0);
            out.println("s1: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out);
            return stage2Out;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Scenario 2: 5 -> 10 -> mapper [9, 10, 11] -> three engine2 tasks (x10) -> demo sums join results to 300. */
    static int runExpandingSingleNext(PrintStream out) {
        var stage1 = doubler("chain.s2.double");
        var stage2 = TaskType.of("chain.s2.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);

        var chained = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("chain-s2-e1"), stage1)
                .stage(config("chain-s2-e2"), stage2,
                        r -> List.of((Integer) r - 1, r, (Integer) r + 1))
                .build();

        try (chained) {
            chained.startAll();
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
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Scenario 3: 5 -> 10 -> parallel layer: engine2 gets [10, 20] (x10), engine3 gets [10] (+1000); returns combined sum (1310). */
    static int runMultiNext(PrintStream out) {
        var stage1 = doubler("chain.s3.double");
        var stage2 = TaskType.of("chain.s3.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);
        var stage3 = TaskType.of("chain.s3.plus1000", Integer.class, Integer.class, (n, ctx) -> n + 1000);

        var chained = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("chain-s3-e1"), stage1)
                .stage(List.of(
                        new LayerEntry<>(config("chain-s3-e2"), stage2, r -> List.of(r, (Integer) r * 2)),
                        new LayerEntry<>(config("chain-s3-e3"), stage3, r -> List.of(r))))
                .build();

        try (chained) {
            chained.startAll();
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
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
