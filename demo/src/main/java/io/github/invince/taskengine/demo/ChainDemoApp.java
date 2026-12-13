package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.chain.ChainTypes;
import io.github.invince.taskengine.chain.LayerEntry;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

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
 * <p>Scenario 4 — nested chain as a stage engine:
 * 5 -[engine1 x2]-> 10 -[sub-chain engine2 x10]-> 100 -[engine4 +1000]-> 1100,
 * and a leaf side branch engine3 (+100) receiving the same 10 -> 110.
 * Only the engine2 branch continues deeper; engine3 is a leaf.
 *
 * <p>Scenario 3 — parallel next layer, one branch a sub-chain:
 * 5 -[engine1 x2]-> 10; branch A (sub-chain) expands [10, 20] into
 * engine2 (x10 -&gt; [100, 200]) then engine4 (+1000 -&gt; [1100, 1200]);
 * branch B expands [10] to leaf engine3 (+100 -&gt; [110]).
 */
public final class ChainDemoApp {

    public static void main(String[] args) {
        int r1 = runSingleNext(System.out);
        int r2 = runExpandingSingleNext(System.out);
        int r3 = runMultiNext(System.out);
        int r4 = runNestedChain(System.out);
        if (r1 != 11 || r2 != 300 || r3 != 2300 || r4 != 1100) System.exit(1);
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
        List<Integer> e4Received = new CopyOnWriteArrayList<>();

        var e4Type = TaskType.of("chain.s3.e4", Integer.class, Integer.class,
                (n, ctx) -> { e4Received.add(n); return n + 1000; });
        var e2Type = TaskType.of("chain.s3.e2", Integer.class, Integer.class, (n, ctx) -> n * 10);
        // branch A: a sub-chain (e2 -> e4) serving as one parallel next engine
        var child = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("chain-s3-e2"), e2Type)
                .stage(config("chain-s3-e4"), e4Type, r -> r)
                .build();
        child.startAll();

        try (child) {
            var e3Type = TaskType.of("chain.s3.e3", Integer.class, Integer.class, (n, ctx) -> n + 100);
            var e1 = doubler("chain.s3.e1");
            var e3Engine = LocalTaskEngines.local(config("chain-s3-e3"), HandlerRegistry.of(e3Type));

            try (e3Engine) {
                // parallel layer: branch A is the pre-built sub-chain, branch B a pre-built leaf engine;
                // both entries carry only their incoming mapper (type derived from the engine)
                var chained = ChainedEngine.builder()
                        .engineFactory(LocalTaskEngines::local)
                        .stage(config("chain-s3-e1"), e1)
                        .stage(List.of(
                                LayerEntry.prebuilt(child, r -> List.of(r, (Integer) r * 2)),
                                LayerEntry.prebuilt(e3Engine, r -> List.of(r))))
                        .build();

                try (chained) {
                    chained.startAll();
                    var started = chained.start(5);
                    var joined = started.join(Duration.ofSeconds(10));
                    int stage1Out = (Integer) joined.stages().get(0).results().get(0);
                    var branchA = joined.stages().stream()
                            .filter(s -> s.queue().equals("chain-s3-e2"))
                            .flatMap(s -> s.results().stream())
                            .map(v -> (Integer) v).sorted().toList();
                    var branchB = joined.stages().stream()
                            .filter(s -> s.queue().equals("chain-s3-e3"))
                            .flatMap(s -> s.results().stream())
                            .map(v -> (Integer) v).sorted().toList();
                    var e4Sorted = e4Received.stream().sorted().toList();
                    var e4Out = e4Sorted.stream().map(n -> n + 1000).toList();
                    int sum = e4Out.stream().mapToInt(Integer::intValue).sum();
                    out.println("s3: 5 -> stage1=" + stage1Out + " branchA-e2=" + branchA
                            + " branchA-e4=" + e4Out + " branchB-e3=" + branchB);
                    return sum;
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Scenario 4 (nested): engine1 -> (sub-chain engine2 -> engine4, leaf engine3). Returns engine4 result (1100). */
    static int runNestedChain(PrintStream out) {
        List<Integer> e4Received = new CopyOnWriteArrayList<>();

        var e4Type = TaskType.of("chain.s4.e4", Integer.class, Integer.class,
                (n, ctx) -> { e4Received.add(n); return n + 1000; });
        var e2Type = TaskType.of("chain.s4.e2", Integer.class, Integer.class, (n, ctx) -> n * 10);
        // sub-chain e2 -> e4, serving as one stage engine of the parent chain
        var child = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("chain-s4-e2"), e2Type)
                .stage(config("chain-s4-e4"), e4Type, r -> r)
                .build();
        child.startAll();

        try (child) {
            var e3Type = TaskType.of("chain.s4.e3", Integer.class, Integer.class, (n, ctx) -> n + 100);
            var e1Plain = doubler("chain.s4.e1");
            var e1Decorated = ChainTypes.continuesTo(e1Plain, e2Type, r -> r);
            e1Decorated = ChainTypes.continuesTo(e1Decorated, e3Type, r -> r);

            var e1Engine = LocalTaskEngines.local(config("chain-s4-e1"), HandlerRegistry.of(e1Decorated));
            var e3Engine = LocalTaskEngines.local(config("chain-s4-e3"), HandlerRegistry.of(e3Type));

            try (EngineManager manager = EngineManager.builder()
                    .engine("chain-s4-e1", e1Engine)
                    .engine("chain-s4-e3", e3Engine)
                    .build()) {
                manager.startAll();
                var parent = ChainedEngine.builder()
                        .stage(e1Plain, e1Engine)
                        .stage(e2Type, child)
                        .stage(e3Type, e3Engine)
                        .then(e1Plain, e2Type)
                        .then(e1Plain, e3Type)
                        .build();

                var started = parent.start(5);
                var joined = started.join(Duration.ofSeconds(10));
                int stage1Out = (Integer) joined.stages().get(0).results().get(0);
                var subOut = joined.stages().stream()
                        .filter(s -> s.queue().equals("chain-s4-e2"))
                        .flatMap(s -> s.results().stream())
                        .map(v -> (Integer) v).sorted().toList();
                var sideOut = joined.stages().stream()
                        .filter(s -> s.queue().equals("chain-s4-e3"))
                        .flatMap(s -> s.results().stream())
                        .map(v -> (Integer) v).sorted().toList();
                int e4Out = e4Received.isEmpty() ? -1 : e4Received.get(0) + 1000;
                out.println("s4: 5 -> stage1=" + stage1Out + " subchain-e2=" + subOut
                        + " e4=" + e4Out + " side-e3=" + sideOut);
                return e4Out;
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
