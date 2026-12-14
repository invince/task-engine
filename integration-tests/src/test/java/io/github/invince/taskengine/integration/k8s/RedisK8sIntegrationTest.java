package io.github.invince.taskengine.integration.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.IntOrString;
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
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.integration.PodWorkerMain;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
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

    @Test
    void tasksExecuteInPodsAndResultsFlowBackThroughRedis() throws Exception {
        String queue = "e2e-" + UUID.randomUUID().toString().substring(0, 8);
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
        var k8sOps = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns,
                        env("TASKENGINE_POD_WORKER_IMAGE", "taskengine/pod-worker:e2e"))
                .env(Map.of("REDIS_HOST", "redis", "REDIS_PORT", "6379", "TASKENGINE_CONCURRENCY", "4"))
                .terminationGracePeriodSeconds(10)
                .build());
        TaskEngine engine = TaskEngines.of(
                new StandardEngineBackendFactory().of(redisOps, k8sOps),
                EngineConfig.builder()
                        .queue(queue)
                        .role(Role.FULL)
                        .spawnMode(SpawnMode.EAGER)
                        .concurrency(2)
                        .claimTimeout(Duration.ofMillis(100))
                        .visibilityTimeout(Duration.ofSeconds(30))
                        .joinPollInterval(Duration.ofMillis(10))
                        .build(),
                registry, codec);
        try {
            engine.start();
            var upper = (io.github.invince.taskengine.api.TaskType<String, String>) registry.get(PodWorkerMain.UPPER);
            var fork = engine.fork(ForkOptions.defaults("e2e-fork"));
            fork.submit(upper, "hello");
            fork.submit(upper, "world");
            fork.submit(upper, "redis");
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
        awaitTrue("worker Jobs removed after engine close", () -> client.batch().v1().jobs()
                .inNamespace(ns).withLabel("iw2-queue", queue).list().getItems().isEmpty(), 60);
    }
}
