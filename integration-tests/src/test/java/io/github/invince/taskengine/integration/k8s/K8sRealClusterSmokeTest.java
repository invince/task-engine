package io.github.invince.taskengine.integration.k8s;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.invince.taskengine.worker.k8s.K8sWorkerBackendOps;
import io.github.invince.taskengine.worker.k8s.K8sWorkerConfig;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.time.Duration;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Real-cluster smoke (control-plane level): spawn a Job through the fabric8
 * backend, see it in list/stats, stop it, see it gone. Pod execution is not
 * required (the job runs `sleep`, and image availability is cluster-local).
 *
 * <p>Enabled only when TASKENGINE_K8S_SMOKE=true (uses the ambient
 * kubeconfig). A dedicated namespace is created and deleted by the test.
 */
@EnabledIfEnvironmentVariable(named = "TASKENGINE_K8S_SMOKE", matches = "true")
class K8sRealClusterSmokeTest {

    private static String namespace() {
        String ns = System.getenv("TASKENGINE_K8S_NAMESPACE");
        return ns == null || ns.isBlank() ? "taskengine-smoke" : ns;
    }

    private static void awaitTrue(String what, BooleanSupplier cond) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(200);
        }
        throw new AssertionError("condition not met within 20s: " + what);
    }

    @Test
    void spawnListStopAgainstRealCluster() throws Exception {
        String ns = namespace();
        KubernetesClient client = new KubernetesClientBuilder().build();
        try {
            client.namespaces().resource(
                    new io.fabric8.kubernetes.api.model.NamespaceBuilder()
                            .withNewMetadata().withName(ns).endMetadata().build())
                    .createOrReplace();
            var config = K8sWorkerConfig.builder(ns, "busybox:latest")
                    .command(java.util.List.of("sleep", "3600"))
                    .build();
            var ops = K8sWorkerBackendOps.create(config);
            var spec = new WorkerSpec("smoke-q", WorkerKind.PERMANENT, 1, "smoke@inst#1", Map.of(), Map.of());
            var query = new WorkerQuery("smoke-q", WorkerKind.PERMANENT);
            try {
                var handle = ops.spawn(spec, () -> {});
                awaitTrue("spawned job listed",
                        () -> ops.list(query).stream().anyMatch(w -> w.workerId().equals(handle.id())));
                var stats = ops.stats("smoke-q");
                assertTrue(stats.actual() >= 1, "stats actual=" + stats.actual());

                ops.stop(handle, StopMode.ABORT);
                awaitTrue("stopped job disappears",
                        () -> ops.list(query).stream().noneMatch(w -> w.workerId().equals(handle.id())));
            } finally {
                ops.close();
            }
        } finally {
            try {
                client.namespaces().withName(ns).delete();
            } catch (RuntimeException ignored) {}
            client.close();
        }
    }
}
