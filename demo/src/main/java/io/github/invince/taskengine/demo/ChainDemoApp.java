package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainEngine;
import io.github.invince.taskengine.chain.ChainTypes;
import io.github.invince.taskengine.chain.NextEdge;
import io.github.invince.taskengine.chain.Stage;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Three minimal chain scenarios over integer pipelines (local stack).
 *
 * <p>Scenario 1 — single next engine, 1:1:
 * engine1 doubles (5 -&gt; 10), engine2 receives the single value and adds 1 (-&gt; 11).
 *
 * <p>Scenario 2 — single next engine, 1:N expansion:
 * engine1 doubles (5 -&gt; 10), the mapper expands to [9, 10, 11], engine2
 * multiplies each by 10 -&gt; [90, 100, 110].
 *
 * <p>Scenario 3 — multiple next engines:
 * engine1 doubles (5 -&gt; 10); main edge expands [10, 20] to engine2 (x10 -&gt; [100, 200]);
 * notify edge expands ["n:10"] to engine3 which records the notification.
 */
public final class ChainDemoApp {

    public static void main(String[] args) {
        int r1 = runSingleNext(System.out);
        int r2 = runExpandingSingleNext(System.out);
        int r3 = runMultiNext(System.out);
        if (r1 != 11 || r2 != 300 || r3 != 300) System.exit(1);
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

    /** Scenario 1: engine2In = engine1Out (single value, 1:1). Returns stage2 result (11). */
    static int runSingleNext(PrintStream out) {
        var stage1Plain = doubler("chain.s1.double");
        var stage2 = TaskType.of("chain.s1.plus1", Integer.class, Integer.class, (n, ctx) -> n + 1);

        var engine2 = LocalTaskEngines.local(config("chain-s1-e2"), HandlerRegistry.of(stage2));
        var edge = NextEdge.main(engine2, stage2, r -> r);
        var stage1 = ChainTypes.stage(stage1Plain, edge);
        var edges = List.of(edge);
        var engine1 = LocalTaskEngines.local(config("chain-s1-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s1-e1", engine1)
                .engine("chain-s1-e2", engine2)
                .build()) {
            manager.startAll();
            var chain = ChainEngine.builder()
                    .stage(new Stage<>(engine1, stage1, edges))
                    .stage(new Stage<>(engine2, stage2, List.of()))
                    .build();
            var started = chain.startChain(stage1Plain, 5);
            var joined = chain.join(started.chainId(), Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            int stage2Out = (Integer) joined.stages().get(1).results().get(0);
            out.println("s1: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out);
            return stage2Out;
        }
    }

    /** Scenario 2: engine2In = List(engine1Out) expanded to [9, 10, 11]. Returns sum (300). */
    static int runExpandingSingleNext(PrintStream out) {
        var stage1Plain = doubler("chain.s2.double");
        var stage2 = TaskType.of("chain.s2.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);

        var engine2 = LocalTaskEngines.local(config("chain-s2-e2"), HandlerRegistry.of(stage2));
        var edge = NextEdge.main(engine2, stage2,
                r -> List.of((Integer) r - 1, r, (Integer) r + 1));
        var stage1 = ChainTypes.stage(stage1Plain, edge);
        var edges = List.of(edge);
        var engine1 = LocalTaskEngines.local(config("chain-s2-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s2-e1", engine1)
                .engine("chain-s2-e2", engine2)
                .build()) {
            manager.startAll();
            var chain = ChainEngine.builder()
                    .stage(new Stage<>(engine1, stage1, edges))
                    .stage(new Stage<>(engine2, stage2, List.of()))
                    .build();
            var started = chain.startChain(stage1Plain, 5);
            var joined = chain.join(started.chainId(), Duration.ofSeconds(10));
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

    /** Scenario 3: main edge expands to engine2, notify edge expands to engine3. Returns engine2 sum (300). */
    static int runMultiNext(PrintStream out) {
        List<String> notes = new CopyOnWriteArrayList<>();
        var stage1Plain = doubler("chain.s3.double");
        var stage2 = TaskType.of("chain.s3.x10", Integer.class, Integer.class, (n, ctx) -> n * 10);
        var notify = TaskType.of("chain.s3.notify", String.class, String.class,
                (in, ctx) -> { notes.add(in); return "noted"; });

        var engine2 = LocalTaskEngines.local(config("chain-s3-e2"), HandlerRegistry.of(stage2));
        var engine3 = LocalTaskEngines.local(config("chain-s3-e3"), HandlerRegistry.of(notify));
        var mainEdge = NextEdge.main(engine2, stage2, r -> List.of(r, (Integer) r * 2));
        var notifyEdge = NextEdge.notify(engine3, notify, r -> List.of("n:" + r));
        var stage1 = ChainTypes.stage(stage1Plain, mainEdge, notifyEdge);
        var edges = List.of(mainEdge, notifyEdge);
        var engine1 = LocalTaskEngines.local(config("chain-s3-e1"), HandlerRegistry.of(stage1));

        try (EngineManager manager = EngineManager.builder()
                .engine("chain-s3-e1", engine1)
                .engine("chain-s3-e2", engine2)
                .engine("chain-s3-e3", engine3)
                .build()) {
            manager.startAll();
            var chain = ChainEngine.builder()
                    .stage(new Stage<>(engine1, stage1, edges))
                    .stage(new Stage<>(engine2, stage2, List.of()))
                    .stage(new Stage<>(engine3, notify, List.of()))
                    .build();
            var started = chain.startChain(stage1Plain, 5);
            var joined = chain.join(started.chainId(), Duration.ofSeconds(10));
            int stage1Out = (Integer) joined.stages().get(0).results().get(0);
            var stage2Out = joined.stages().stream()
                    .filter(s -> s.queue().equals("chain-s3-e2"))
                    .flatMap(s -> s.results().stream())
                    .map(v -> (Integer) v).sorted().toList();
            int sum = stage2Out.stream().mapToInt(Integer::intValue).sum();
            var sortedNotes = new ArrayList<>(notes);
            sortedNotes.sort(Comparator.naturalOrder());
            out.println("s3: 5 -> stage1=" + stage1Out + " stage2=" + stage2Out + " sum=" + sum
                    + " notes=" + sortedNotes);
            return sum;
        }
    }
}
