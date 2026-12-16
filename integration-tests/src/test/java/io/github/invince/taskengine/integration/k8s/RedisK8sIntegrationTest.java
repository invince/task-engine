package io.github.invince.taskengine.integration.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.integration.PodWorkerMain;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.k8s.K8sWorkerBackendOps;
import io.github.invince.taskengine.worker.k8s.K8sWorkerConfig;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

/**
 * End-to-end: submit-side engine (this JVM) publishes tasks to a Redis
 * running in the cluster; its K8s worker backend spawns Jobs whose pods run
 * PodWorkerMain (image built from the shaded pod-worker jar, imported into
 * the cluster beforehand) and claim/execute them from that Redis in-cluster.
 * The test JVM reaches Redis via a port-forward to the redis pod.
 *
 * <p>Enabled only when TASKENGINE_K8S_E2E=true. Requires the pod-worker
 * image (env TASKENGINE_POD_WORKER_IMAGE, default taskengine/pod-worker:e2e)
 * to be present in the cluster's image store (k3d image import).
 * Cases: E1 basic flow; E2 pod kill mid-task → lease reclaim by replacement
 * pod; E3 scale (50 tasks); E4 ONESHOT workers; E5 unpullable worker image;
 * E6 graceful drain on SIGTERM; E7 pod worker reconnects after the Redis
 * pod is killed and replaced behind the same Service.
 */
@EnabledIfEnvironmentVariable(named = "TASKENGINE_K8S_E2E", matches = "true")
class RedisK8sIntegrationTest {

    private static KubernetesClient client;
    private static String ns;
    private static LocalPortForward portForward;
    private static int redisLocalPort;

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }

    @BeforeAll
    static void setUp() throws Exception {
        ns = env("TASKENGINE_K8S_E2E_NAMESPACE", "taskengine-e2e");
        client = new KubernetesClientBuilder().build();
        client.namespaces().resource(new io.fabric8.kubernetes.api.model.NamespaceBuilder()
                .withNewMetadata().withName(ns).endMetadata().build()).createOrReplace();
        awaitTrue("namespace Active", () -> "Active".equals(
                client.namespaces().withName(ns).get().getStatus().getPhase()), 30);

        // In-cluster Redis: Deployment + Service (pod reaches it as redis:6379).
        client.apps().deployments().inNamespace(ns).resource(new DeploymentBuilder()
                .withNewMetadata().withName("redis").addToLabels("app", "redis").endMetadata()
                .withNewSpec().withReplicas(1)
                .withNewSelector().addToMatchLabels("app", "redis").endSelector()
                .withNewTemplate()
                    .withNewMetadata().addToLabels("app", "redis").endMetadata()
                    .withNewSpec().addNewContainer().withName("redis").withImage("redis:7-alpine")
                        .addNewPort().withContainerPort(6379).endPort().endContainer().endSpec()
                .endTemplate().endSpec().build()).createOrReplace();
        client.services().inNamespace(ns).resource(new ServiceBuilder()
                .withNewMetadata().withName("redis").endMetadata()
                .withNewSpec().addNewPort().withPort(6379)
                    .withTargetPort(new IntOrString(6379)).endPort()
                .addToSelector("app", "redis").endSpec().build()).createOrReplace();

        awaitTrue("redis pod Running", () -> client.pods().inNamespace(ns)
                .withLabel("app", "redis").list().getItems().stream()
                .anyMatch(p -> "Running".equals(p.getStatus().getPhase())), 120);
        String redisPod = client.pods().inNamespace(ns).withLabel("app", "redis").list().getItems()
                .get(0).getMetadata().getName();
        portForward = client.pods().inNamespace(ns).withName(redisPod).portForward(6379);
        redisLocalPort = portForward.getLocalPort();
        awaitTrue("redis answers PING via port-forward", () -> {
            try (Jedis jedis = new Jedis("127.0.0.1", redisLocalPort)) {
                return "PONG".equals(jedis.ping());
            } catch (RuntimeException e) {
                return false;
            }
        }, 30);
    }

    @AfterAll
    static void tearDown() {
        if (portForward != null) {
            try { portForward.close(); } catch (Exception ignored) {}
        }
        try { client.namespaces().withName(ns).delete(); } catch (RuntimeException ignored) {}
        client.close();
    }

    private static void awaitTrue(String what, BooleanSupplier cond, long seconds) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (System.nanoTime() < deadline) {
            boolean ok;
            try { ok = cond.getAsBoolean(); } catch (RuntimeException e) { ok = false; }
            if (ok) return;
            Thread.sleep(250);
        }
        throw new AssertionError("condition not met within " + seconds + "s: " + what);
    }

    private static List<Pod> workerPods(String queue) {
        return client.pods().inNamespace(ns).withLabel("iw2-queue", queue).list().getItems();
    }

    private static String podLog(Pod pod) {
        try {
            return client.pods().inNamespace(ns).withName(pod.getMetadata().getName())
                    .inContainer("worker").getLog();
        } catch (RuntimeException e) {
            return "";
        }
    }

    /** Submit-side engine: Redis via port-forward, workers via K8s Jobs. */
    private TaskEngine newEngine(String queue, SpawnMode spawnMode, WorkerKind kind,
                                 String image, Map<String, String> podEnv) {
        HandlerRegistry registry = PodWorkerMain.registry();
        Codec codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = new HashMap<>();
        Map<String, Class<?>> resultTypes = new HashMap<>();
        for (String id : registry.typeIds()) {
            inputTypes.put(id, registry.get(id).inputType());
            resultTypes.put(id, registry.get(id).resultType());
        }
        var redisOps = RedisTaskBackendOps.standalone(
                new HostAndPort("127.0.0.1", redisLocalPort), codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofSeconds(30))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        Map<String, String> env = new HashMap<>(Map.of(
                "REDIS_HOST", "redis", "REDIS_PORT", "6379", "TASKENGINE_CONCURRENCY", "4"));
        env.putAll(podEnv);
        var k8sOps = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, image)
                .env(env)
                .terminationGracePeriodSeconds(10)
                .build());
        return TaskEngines.of(
                new StandardEngineBackendFactory().of(redisOps, k8sOps),
                EngineConfig.builder()
                        .queue(queue)
                        .role(Role.FULL)
                        .spawnMode(spawnMode)
                        .defaultWorkerKind(kind)
                        .concurrency(2)
                        .claimTimeout(Duration.ofMillis(100))
                        .visibilityTimeout(Duration.ofSeconds(30))
                        .joinPollInterval(Duration.ofMillis(10))
                        .build(),
                registry, codec);
    }

    @SuppressWarnings("unchecked")
    private TaskType<String, String> upper() {
        return (TaskType<String, String>) PodWorkerMain.registry().get(PodWorkerMain.UPPER);
    }

    private String newQueue() {
        return "e2e-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private void awaitJobsGone(String queue) throws Exception {
        awaitTrue("worker Jobs removed for " + queue, () -> client.batch().v1().jobs()
                .inNamespace(ns).withLabel("iw2-queue", queue).list().getItems().isEmpty(), 60);
    }

    @Test
    void tasksExecuteInPodsAndResultsFlowBackThroughRedis() throws Exception {
        String queue = newQueue();
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"), Map.of());
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-fork"));
            fork.submit(upper(), "hello");
            fork.submit(upper(), "world");
            fork.submit(upper(), "redis");
            fork.seal();
            var joined = fork.join(Duration.ofSeconds(180));
            assertEquals(List.of("HELLO", "WORLD", "REDIS"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "results must come from pod execution, joined=" + joined);
            assertTrue(joined.failures().isEmpty(), "no failures expected: " + joined.failures());
            long jobs = client.batch().v1().jobs().inNamespace(ns)
                    .withLabel("iw2-queue", queue).list().getItems().size();
            assertTrue(jobs >= 1, "worker Jobs must exist in cluster, jobs=" + jobs);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void killedPodTaskIsReclaimedAndCompletedByReplacement() throws Exception {
        String queue = newQueue();
        // Short podium lease so reclaim is observable quickly: the claimer's
        // (pod-side) visibility timeout governs lease expiry.
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"),
                Map.of("TASKENGINE_VISIBILITY_SECONDS", "5"));
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-kill-fork"));
            fork.submit(upper(), "slow:20000:reclaim-me");
            fork.seal();
            awaitTrue("pod executing slow task", () -> workerPods(queue).stream()
                    .anyMatch(p -> podLog(p).contains("executing:slow:20000:reclaim-me")), 120);
            String victim = workerPods(queue).stream()
                    .filter(p -> podLog(p).contains("executing:slow:20000:reclaim-me"))
                    .findFirst().orElseThrow().getMetadata().getName();
            // Kill the pod mid-execution; the Job controller creates a
            // replacement pod, which reclaims the task after lease expiry.
            client.pods().inNamespace(ns).withName(victim).delete();
            var joined = fork.join(Duration.ofSeconds(240));
            assertEquals(List.of("RECLAIM-ME"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "reclaimed task must complete exactly once, joined=" + joined);
            assertTrue(joined.failures().isEmpty(), "no failures expected: " + joined.failures());
            awaitTrue("replacement pod exists", () -> workerPods(queue).stream()
                    .anyMatch(p -> !p.getMetadata().getName().equals(victim)), 60);
            // Evidence the replacement pod (not the victim) executed the task:
            // its log carries the executing: line printed at handler entry.
            awaitTrue("replacement pod logged execution", () -> workerPods(queue).stream()
                    .filter(p -> !p.getMetadata().getName().equals(victim))
                    .anyMatch(p -> podLog(p).contains("executing:slow:20000:reclaim-me")), 60);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void slowTasksCompleteAcrossMultiplePods() throws Exception {
        String queue = newQueue();
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"), Map.of());
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-scale-fork"));
            // Slow tasks (3s each) force spread across pods; 50 plain fast
            // tasks could all be claimed by the first pod to boot.
            List<String> inputs = IntStream.range(0, 12).mapToObj(i -> "task-" + i).toList();
            for (String in : inputs) fork.submit(upper(), "slow:3000:" + in);
            fork.seal();
            var joined = fork.join(Duration.ofSeconds(240));
            assertEquals(inputs.size(), joined.results().size(),
                    "all tasks complete, joined=" + joined.state() + " failures=" + joined.failures());
            var got = joined.results().stream().map(r -> (String) r.value()).collect(Collectors.toSet());
            assertEquals(inputs.stream().map(s -> s.toUpperCase(java.util.Locale.ROOT)).collect(Collectors.toSet()), got);
            long executingPods = workerPods(queue).stream()
                    .filter(p -> podLog(p).contains("executing:slow:3000:")).count();
            assertTrue(executingPods >= 2,
                    "work must spread over >=2 pods, executingPods=" + executingPods);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void oneshotWorkersExecuteTasks() throws Exception {
        String queue = newQueue();
        TaskEngine engine = newEngine(queue, SpawnMode.LAZY, WorkerKind.ONESHOT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"), Map.of());
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-oneshot-fork"));
            fork.submit(upper(), "one");
            fork.submit(upper(), "shot");
            fork.seal();
            engine.requestWorker(WorkerKind.ONESHOT);
            var joined = fork.join(Duration.ofSeconds(240));
            assertEquals(List.of("ONE", "SHOT"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "oneshot pods must execute, joined=" + joined);
            long oneshotJobs = client.batch().v1().jobs().inNamespace(ns)
                    .withLabel("iw2-queue", queue).withLabel("iw2-kind", "oneshot")
                    .list().getItems().size();
            assertTrue(oneshotJobs >= 1, "oneshot worker Jobs must exist, jobs=" + oneshotJobs);
            // The pod program exits on its own when idle (TASKENGINE_KIND=ONESHOT
            // path in PodWorkerMain), so the Job must reach succeeded>=1
            // without the submit-side engine being closed first.
            awaitTrue("oneshot Job completed naturally", () -> client.batch().v1().jobs().inNamespace(ns)
                    .withLabel("iw2-queue", queue).withLabel("iw2-kind", "oneshot")
                    .list().getItems().stream()
                    .anyMatch(j -> j.getStatus() != null && j.getStatus().getSucceeded() != null
                            && j.getStatus().getSucceeded() >= 1), 120);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void gracefulStopDrainsInFlightTaskInPod() throws Exception {
        String queue = newQueue();
        // Pod spec termination grace is 10s (newEngine); handler sleeps 4s
        // and the pod-side drain budget is 8s so it fits with margin.
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"),
                Map.of("TASKENGINE_GRACE_SECONDS", "8"));
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-drain-fork"));
            fork.submit(upper(), "slow:4000:drain-me");
            fork.seal();
            awaitTrue("pod executing slow task", () -> workerPods(queue).stream()
                    .anyMatch(p -> podLog(p).contains("executing:slow:4000:drain-me")), 120);
            // GRACEFUL stop (abortOnClose=false): K8s deletes the Job, kubelet
            // SIGTERMs the pod; the pod must finish the in-flight handler
            // within grace instead of interrupting it.
            engine.stop();
            var joined = fork.join(Duration.ofSeconds(60)).requireAllSucceeded();
            assertEquals(List.of("DRAIN-ME"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "in-flight task must complete during graceful drain: " + joined);
            awaitTrue("pod exited after drain", () -> workerPods(queue).isEmpty(), 60);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void unpullableWorkerImageLeavesJoinIncomplete() throws Exception {
        String queue = newQueue();
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                "busybox:no-such-tag-taskengine-xyz", Map.of());
        try {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("e2e-pullfail-fork"));
            fork.submit(upper(), "hello");
            fork.seal();
            awaitTrue("pod in ImagePullBackOff/ErrImagePull", () -> workerPods(queue).stream()
                    .flatMap(p -> p.getStatus().getContainerStatuses().stream())
                    .anyMatch(st -> st.getState() != null && st.getState().getWaiting() != null
                            && ("ImagePullBackOff".equals(st.getState().getWaiting().getReason())
                                    || "ErrImagePull".equals(st.getState().getWaiting().getReason()))), 90);
            var joined = fork.join(Duration.ofSeconds(30));
            assertEquals(JoinState.TIMED_OUT, joined.state(),
                    "join must time out when pods cannot start, joined=" + joined);
            assertTrue(joined.results().isEmpty(), "no results without workers: " + joined);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }

    @Test
    void podWorkerReconnectsAfterRedisPodKilledAndReplaced() throws Exception {
        String queue = newQueue();
        TaskEngine engine = newEngine(queue, SpawnMode.EAGER, WorkerKind.PERMANENT,
                env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"), Map.of());
        try {
            engine.start();
            var fork1 = engine.fork(ForkOptions.defaults("e2e-reconnect-1"));
            fork1.submit(upper(), "slow:2000:before-restart");
            fork1.seal();
            assertEquals(List.of("BEFORE-RESTART"),
                    fork1.join(Duration.ofSeconds(180)).requireAllSucceeded()
                            .results().stream().map(r -> r.value()).toList());
            awaitTrue("worker pod executed first task", () -> workerPods(queue).stream()
                    .anyMatch(p -> podLog(p).contains("executing:slow:2000:before-restart")), 60);
            // Snapshot every pre-kill worker pod (name -> uid); the reconnect
            // proof below is that one of these very pods (same uid, never
            // restarted) executes again after the Redis replacement.
            Map<String, String> workersBefore = new HashMap<>();
            for (var p : workerPods(queue)) {
                if ("Running".equals(p.getStatus().getPhase())) {
                    workersBefore.put(p.getMetadata().getName(), p.getMetadata().getUid());
                }
            }
            assertTrue(!workersBefore.isEmpty(), "at least one worker pod must be Running");

            // Kill the Redis pod; the Deployment replaces it behind the same
            // Service (the submit-side port-forward dies with the old pod).
            var redisPods = client.pods().inNamespace(ns).withLabel("app", "redis").list().getItems();
            String oldRedisName = redisPods.get(0).getMetadata().getName();
            String oldRedisUid = redisPods.get(0).getMetadata().getUid();
            client.pods().inNamespace(ns).withName(oldRedisName).delete();
            awaitTrue("replacement redis pod Running", () -> client.pods().inNamespace(ns)
                    .withLabel("app", "redis").list().getItems().stream()
                    .anyMatch(p -> "Running".equals(p.getStatus().getPhase())
                            && !oldRedisUid.equals(p.getMetadata().getUid())), 120);
            String newRedisPod = client.pods().inNamespace(ns).withLabel("app", "redis").list().getItems().stream()
                    .filter(p -> !oldRedisUid.equals(p.getMetadata().getUid()))
                    .findFirst().orElseThrow().getMetadata().getName();
            // Rebind on the same local port so the already-running submit-side
            // engine's pool reconnects to the replacement pod.
            portForward.close();
            portForward = client.pods().inNamespace(ns).withName(newRedisPod).portForward(6379, redisLocalPort);
            awaitTrue("redis answers PING via rebound port-forward", () -> {
                try (Jedis jedis = new Jedis("127.0.0.1", redisLocalPort)) {
                    return "PONG".equals(jedis.ping());
                } catch (RuntimeException e) {
                    return false;
                }
            }, 60);

            // The same worker pod (never restarted) must reconnect through
            // the Service and execute again against the fresh Redis.
            var fork2 = engine.fork(ForkOptions.defaults("e2e-reconnect-2"));
            fork2.submit(upper(), "slow:2000:after-restart");
            fork2.seal();
            assertEquals(List.of("AFTER-RESTART"),
                    fork2.join(Duration.ofSeconds(180)).requireAllSucceeded()
                            .results().stream().map(r -> r.value()).toList(),
                    "pod worker must reconnect to the replacement Redis and execute");
            awaitTrue("a pre-kill worker pod (same uid) executed after restart", () -> workerPods(queue).stream()
                    .anyMatch(p -> p.getMetadata().getUid().equals(
                                    workersBefore.get(p.getMetadata().getName()))
                            && podLog(p).contains("executing:slow:2000:after-restart")), 60);
        } finally {
            engine.close();
        }
        awaitJobsGone(queue);
    }
}
