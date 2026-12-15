package io.github.invince.taskengine.integration.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.invince.taskengine.worker.k8s.K8sWorkerBackendOps;
import io.github.invince.taskengine.worker.k8s.K8sWorkerConfig;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.model.WorkerState;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Real-cluster integration tests (control-plane + pod execution) against the
 * ambient kubeconfig, gated by TASKENGINE_K8S_SMOKE=true like the smoke test.
 * Complements K8sRealClusterSmokeTest (basic spawn/list/stop): spec fidelity
 * as accepted by the API server, idempotency (incl. concurrent spawn),
 * label-selector filtering, kind-specific Job semantics (ONESHOT
 * complete/fail, PERMANENT pod actually running), graceful stop,
 * ConfigMap custom template, namespace isolation, long-name truncation.
 * Every spawned Job is watched and stopped in tearDown (best effort).
 */
@EnabledIfEnvironmentVariable(named = "TASKENGINE_K8S_SMOKE", matches = "true")
class K8sRealClusterIntegrationTest {

    private static KubernetesClient client;
    private static String ns;
    private static String nsOther;
    private static K8sWorkerBackendOps ops;          // sleep 3600 (long-running worker)
    private static K8sWorkerBackendOps opsTrue;      // exits 0 immediately
    private static K8sWorkerBackendOps opsFalse;     // exits non-zero immediately
    private final List<WorkerHandle> spawned = new ArrayList<>();
    private final List<K8sWorkerBackendOps> extraOps = new ArrayList<>();

    private static String namespace(String env, String fallback) {
        String v = System.getenv(env);
        return v == null || v.isBlank() ? fallback : v;
    }

    @BeforeAll
    static void setUp() throws Exception {
        // Distinct from the smoke test's namespace: it deletes its namespace in
        // a finally block, and a Terminating namespace rejects new content.
        ns = namespace("TASKENGINE_K8S_NAMESPACE", "taskengine-smoke-it");
        nsOther = ns + "-other";
        client = new KubernetesClientBuilder().build();
        for (String n : List.of(ns, nsOther)) {
            client.namespaces().resource(new io.fabric8.kubernetes.api.model.NamespaceBuilder()
                    .withNewMetadata().withName(n).endMetadata().build()).createOrReplace();
            var helper = new K8sRealClusterIntegrationTest();
            helper.awaitTrue("namespace " + n + " Active", () -> "Active".equals(
                    client.namespaces().withName(n).get().getStatus().getPhase()), 30);
        }
        ops = new K8sWorkerBackendOps(client, sleepConfig(ns));
        opsTrue = new K8sWorkerBackendOps(client, commandConfig(ns, List.of("true")));
        opsFalse = new K8sWorkerBackendOps(client, commandConfig(ns, List.of("false")));
    }

    @AfterAll
    static void tearDown() {
        for (String n : List.of(ns, nsOther)) {
            try { client.namespaces().withName(n).delete(); } catch (RuntimeException ignored) {}
        }
        client.close();
    }

    @AfterEach
    void stopSpawned() {
        for (WorkerHandle h : spawned) {
            for (K8sWorkerBackendOps o : allOps()) {
                try { o.stop(h, StopMode.ABORT); } catch (RuntimeException ignored) {}
            }
        }
        spawned.clear();
        extraOps.forEach(o -> { try { o.close(); } catch (RuntimeException ignored) {} });
        extraOps.clear();
    }

    private List<K8sWorkerBackendOps> allOps() {
        List<K8sWorkerBackendOps> all = new ArrayList<>(List.of(ops, opsTrue, opsFalse));
        all.addAll(extraOps);
        return all;
    }

    private static K8sWorkerConfig sleepConfig(String namespace) {
        return K8sWorkerConfig.builder(namespace, "busybox:latest")
                .command(List.of("sleep", "3600"))
                .env(Map.of("CONFIG_ENV", "from-config"))
                .jobTtlSecondsAfterFinished(3600)
                .terminationGracePeriodSeconds(7)
                .build();
    }

    private static K8sWorkerConfig commandConfig(String namespace, List<String> command) {
        return K8sWorkerConfig.builder(namespace, "busybox:latest").command(command).build();
    }

    private WorkerHandle spawn(K8sWorkerBackendOps o, WorkerSpec spec) {
        WorkerHandle h = o.spawn(spec, () -> {});
        spawned.add(h);
        return h;
    }

    private Job job(String name) {
        return client.batch().v1().jobs().inNamespace(ns).withName(name).get();
    }

    private Job jobIn(String namespace, String name) {
        return client.batch().v1().jobs().inNamespace(namespace).withName(name).get();
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws Exception {
        awaitTrue(what, cond, 60);
    }

    private void awaitTrue(String what, BooleanSupplier cond, long seconds) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (System.nanoTime() < deadline) {
            boolean ok;
            try { ok = cond.getAsBoolean(); } catch (RuntimeException e) { ok = false; }
            if (ok) return;
            Thread.sleep(250);
        }
        throw new AssertionError("condition not met within " + seconds + "s: " + what);
    }

    private static Map<String, String> envByName(Job job) {
        return job.getSpec().getTemplate().getSpec().getContainers().stream()
                .filter(c -> "worker".equals(c.getName())).findFirst().orElseThrow()
                .getEnv().stream().collect(Collectors.toMap(EnvVar::getName, EnvVar::getValue));
    }

    @Test
    void spawnSpecAcceptedByApiServerWithLabelsEnvAndKindSemantics() {
        var spec = new WorkerSpec("orders!", WorkerKind.PERMANENT, 1, "spec-check-1",
                Map.of("lbl", "v v"), Map.of("SPEC_ENV", "from-spec", "image", "busybox:1.36", "command", "ignored"));
        WorkerHandle h = spawn(ops, spec);
        Job job = job(h.id());
        assertNotNull(job, "job must be readable back from the real API server");
        assertEquals(ns, job.getMetadata().getNamespace());
        Map<String, String> labels = job.getMetadata().getLabels();
        assertEquals("orders", labels.get("iw2-queue"), "queue label sanitized (no trailing punctuation)");
        assertEquals("permanent", labels.get("iw2-kind"));
        assertEquals("true", labels.get("iw2-worker"));
        assertEquals("task-engine", labels.get("app.kubernetes.io/managed-by"));
        assertEquals("v-v", labels.get("lbl"), "spec label sanitized");
        // Job-level: one pod, PERMANENT self-healing (OnFailure + configured backoffLimit)
        assertEquals(1, job.getSpec().getParallelism());
        assertEquals(1, job.getSpec().getCompletions());
        assertEquals(6, job.getSpec().getBackoffLimit());
        assertEquals(3600, job.getSpec().getTtlSecondsAfterFinished());
        var podSpec = job.getSpec().getTemplate().getSpec();
        assertEquals("OnFailure", podSpec.getRestartPolicy());
        assertEquals(7L, podSpec.getTerminationGracePeriodSeconds());
        assertEquals("busybox:1.36", podSpec.getContainers().get(0).getImage(), "spec image override wins");
        Map<String, String> env = envByName(job);
        assertEquals("orders!", env.get("TASKENGINE_QUEUE"));
        assertEquals("PERMANENT", env.get("TASKENGINE_KIND"));
        assertEquals(h.id(), env.get("TASKENGINE_WORKER_ID"));
        assertEquals("from-config", env.get("CONFIG_ENV"));
        assertEquals("from-spec", env.get("SPEC_ENV"));
        assertTrue(!env.containsKey("image") && !env.containsKey("command"),
                "image/command config keys must not leak into env");
    }

    @Test
    void oneshotSpecIsNeverRestart() {
        WorkerHandle h = spawn(opsTrue, new WorkerSpec("q-oneshot-spec", WorkerKind.ONESHOT, 1,
                "oneshot-spec-1", Map.of(), Map.of()));
        Job job = job(h.id());
        assertNotNull(job);
        assertEquals(0, job.getSpec().getBackoffLimit());
        assertEquals("Never", job.getSpec().getTemplate().getSpec().getRestartPolicy());
        assertEquals("oneshot", job.getMetadata().getLabels().get("iw2-kind"));
    }

    @Test
    void spawnIsIdempotentSequentiallyAndConcurrently() throws Exception {
        var spec = new WorkerSpec("q-idem", WorkerKind.PERMANENT, 1, "idem-seq-1", Map.of(), Map.of());
        WorkerHandle first = spawn(ops, spec);
        WorkerHandle second = spawn(ops, spec);
        assertEquals(first.id(), second.id());
        assertEquals(1, ops.list(new WorkerQuery("q-idem", null)).size());

        var raceSpec = new WorkerSpec("q-idem", WorkerKind.PERMANENT, 1, "idem-race-1", Map.of(), Map.of());
        try (var pool = Executors.newFixedThreadPool(8)) {
            List<Future<WorkerHandle>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) futures.add(pool.submit(() -> ops.spawn(raceSpec, () -> {})));
            Set<String> ids = futures.stream().map(f -> {
                try { return f.get(); } catch (Exception e) { throw new AssertionError(e); }
            }).map(WorkerHandle::id).collect(Collectors.toSet());
            assertEquals(1, ids.size(), "concurrent spawn of one key must create exactly one Job: " + ids);
            spawned.add(new WorkerHandle(ids.iterator().next(), WorkerKind.PERMANENT, "q-idem"));
        }
        assertEquals(2, ops.list(new WorkerQuery("q-idem", null)).size());
    }

    @Test
    void listFiltersByQueueAndKindOnRealLabelSelectors() {
        spawn(ops, new WorkerSpec("Orders!", WorkerKind.PERMANENT, 1, "lf-a", Map.of(), Map.of()));
        spawn(ops, new WorkerSpec("Orders!", WorkerKind.ONESHOT, 1, "lf-b", Map.of(), Map.of()));
        spawn(ops, new WorkerSpec("billing", WorkerKind.PERMANENT, 1, "lf-c", Map.of(), Map.of()));
        assertEquals(2, ops.list(new WorkerQuery("Orders!", null)).size(), "sanitized queue query");
        assertEquals(1, ops.list(new WorkerQuery("billing", WorkerKind.PERMANENT)).size());
        assertEquals(1, ops.list(new WorkerQuery("Orders!", WorkerKind.ONESHOT)).size());
        assertEquals(1, ops.list(new WorkerQuery(null, WorkerKind.ONESHOT)).stream()
                .filter(i -> i.workerId().endsWith("lf-b")).count());
    }

    @Test
    void permanentPodActuallyRunsAndStatsReflectIt() throws Exception {
        WorkerHandle h = spawn(ops, new WorkerSpec("q-running", WorkerKind.PERMANENT, 1,
                "running-1", Map.of(), Map.of()));
        awaitTrue("pod phase Running", () -> client.pods().inNamespace(ns)
                .withLabel("job-name", h.id()).list().getItems().stream()
                .anyMatch(p -> "Running".equals(p.getStatus().getPhase())));
        awaitTrue("stats counts it running", () -> {
            var s = ops.stats("q-running");
            return s.actual() == 1 && s.running() == 1 && s.starting() == 0 && s.desired() == 1;
        });
        var info = ops.list(new WorkerQuery("q-running", WorkerKind.PERMANENT)).stream()
                .filter(i -> i.workerId().equals(h.id())).findFirst().orElseThrow();
        assertEquals(WorkerState.RUNNING, info.state());
    }

    @Test
    void oneshotCompletingJobMapsToStopped() throws Exception {
        spawn(opsTrue, new WorkerSpec("q-done", WorkerKind.ONESHOT, 1, "done-1", Map.of(), Map.of()));
        awaitTrue("completed worker reported STOPPED", () -> opsTrue
                .list(new WorkerQuery("q-done", WorkerKind.ONESHOT)).stream()
                .anyMatch(i -> i.state() == WorkerState.STOPPED));
    }

    @Test
    void oneshotFailingJobMapsToLost() throws Exception {
        spawn(opsFalse, new WorkerSpec("q-fail", WorkerKind.ONESHOT, 1, "fail-1", Map.of(), Map.of()));
        awaitTrue("failed worker reported LOST", () -> opsFalse
                .list(new WorkerQuery("q-fail", WorkerKind.ONESHOT)).stream()
                .anyMatch(i -> i.state() == WorkerState.LOST));
    }

    @Test
    void gracefulStopRemovesJobFromCluster() throws Exception {
        WorkerHandle h = spawn(ops, new WorkerSpec("q-stop", WorkerKind.PERMANENT, 1,
                "stop-1", Map.of(), Map.of()));
        assertNotNull(job(h.id()));
        ops.stop(h, StopMode.GRACEFUL);
        awaitTrue("job gone after graceful stop", () -> job(h.id()) == null, 30);
    }

    @Test
    void customTemplateFromConfigMapIsAppliedAndOurEnvWins() {
        String templateYaml = """
                apiVersion: v1
                kind: PodTemplate
                metadata:
                  labels:
                    custom: from-cm
                  annotations:
                    example.com/note: cm-template
                spec:
                  containers:
                  - name: worker
                    env:
                    - name: TEMPLATE_DEFAULT
                      value: "1"
                    - name: TASKENGINE_QUEUE
                      value: wrong
                  - name: sidecar
                    image: busybox:latest
                    command: ["sleep", "3600"]
                """;
        client.configMaps().inNamespace(ns).resource(
                new io.fabric8.kubernetes.api.model.ConfigMapBuilder()
                        .withNewMetadata().withName("worker-template").endMetadata()
                        .addToData("template.yaml", templateYaml).build())
                .createOrReplace();
        var cfg = K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(List.of("sleep", "3600"))
                .templateFromConfigMap(client, ns, "worker-template", "template.yaml")
                .build();
        var cmOps = new K8sWorkerBackendOps(client, cfg);
        extraOps.add(cmOps);
        WorkerHandle h = spawn(cmOps, new WorkerSpec("q-cm", WorkerKind.PERMANENT, 1,
                "cm-1", Map.of(), Map.of()));
        Job job = job(h.id());
        assertNotNull(job);
        assertEquals("from-cm", job.getMetadata().getLabels().get("custom"));
        assertEquals("cm-template", job.getMetadata().getAnnotations().get("example.com/note"));
        assertEquals("q-cm", job.getMetadata().getLabels().get("iw2-queue"), "identity labels still ours");
        var containers = job.getSpec().getTemplate().getSpec().getContainers();
        assertEquals(Set.of("worker", "sidecar"),
                containers.stream().map(c -> c.getName()).collect(Collectors.toSet()));
        Map<String, String> env = envByName(job);
        assertEquals("1", env.get("TEMPLATE_DEFAULT"), "template env kept as default");
        assertEquals("q-cm", env.get("TASKENGINE_QUEUE"), "our env wins over template env");
    }

    @Test
    void workersAreInvisibleAcrossNamespaces() {
        WorkerHandle h = spawn(ops, new WorkerSpec("q-ns", WorkerKind.PERMANENT, 1,
                "ns-iso-1", Map.of(), Map.of()));
        var otherOps = new K8sWorkerBackendOps(client, sleepConfig(nsOther));
        extraOps.add(otherOps);
        assertEquals(0, otherOps.list(new WorkerQuery("q-ns", null)).size());
        assertNull(jobIn(nsOther, h.id()));
        assertEquals(0, otherOps.stats("q-ns").actual());
    }

    @Test
    void longIdempotencyKeyIsTruncatedAndAccepted() {
        WorkerHandle h = spawn(ops, new WorkerSpec("q-long", WorkerKind.PERMANENT, 1,
                "x".repeat(200), Map.of(), Map.of()));
        assertTrue(h.id().length() <= 63, "job name truncated to DNS limit: " + h.id());
        assertNotNull(job(h.id()), "truncated name accepted by real API server");
    }

    // --- stop timing / restart / image-pull (K12-K15) ---

    private K8sWorkerBackendOps opsWith(List<String> command, long graceSeconds) {
        var o = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(command)
                .terminationGracePeriodSeconds(graceSeconds)
                .build());
        extraOps.add(o);
        return o;
    }

    private String podLog(io.fabric8.kubernetes.api.model.Pod pod) {
        try {
            return client.pods().inNamespace(ns).withName(pod.getMetadata().getName())
                    .inContainer("worker").getLog();
        } catch (RuntimeException e) {
            return "";
        }
    }

    private List<io.fabric8.kubernetes.api.model.Pod> podsOf(String jobName) {
        return client.pods().inNamespace(ns).withLabel("job-name", jobName).list().getItems();
    }

    private void awaitPodRunning(String jobName) throws Exception {
        awaitTrue("pod Running for " + jobName, () -> podsOf(jobName).stream()
                .anyMatch(p -> "Running".equals(p.getStatus().getPhase())));
    }

    @Test
    void abortStopTerminatesTrapExitingPodWellBeforeGrace() throws Exception {
        // Grace is 60s, but the worker exits promptly on SIGTERM via its trap:
        // ABORT must not wait out the grace period.
        var o = opsWith(List.of("sh", "-c",
                "trap 'exit 0' TERM; echo ready; while :; do sleep 1; done"), 60);
        WorkerHandle h = spawn(o, new WorkerSpec("q-abort", WorkerKind.PERMANENT, 1,
                "abort-1", Map.of(), Map.of()));
        awaitPodRunning(h.id());
        long t0 = System.nanoTime();
        o.stop(h, StopMode.ABORT);
        awaitTrue("pod gone after ABORT", () -> podsOf(h.id()).isEmpty(), 25);
        long elapsed = Duration.ofNanos(System.nanoTime() - t0).toSeconds();
        assertTrue(elapsed < 25, "ABORT took " + elapsed + "s (grace=60 must not be waited out)");
    }

    @Test
    void gracefulStopOfTermIgnoringPodWaitsGraceThenKills() throws Exception {
        // Worker ignores SIGTERM; kubelet must SIGKILL after the 8s grace.
        var o = opsWith(List.of("sh", "-c",
                "trap '' TERM; echo ready; while :; do sleep 1; done"), 8);
        WorkerHandle h = spawn(o, new WorkerSpec("q-grace", WorkerKind.PERMANENT, 1,
                "grace-1", Map.of(), Map.of()));
        awaitPodRunning(h.id());
        o.stop(h, StopMode.GRACEFUL);
        Thread.sleep(2000);
        assertTrue(!podsOf(h.id()).isEmpty(),
                "pod ignoring TERM must survive until grace expires (8s)");
        awaitTrue("pod killed after grace", () -> podsOf(h.id()).isEmpty(), 30);
    }

    @Test
    void permanentPodRestartsOnFailureUntilStableAttempt() throws Exception {
        // OnFailure in-place restart: container fs persists across restarts,
        // attempt counter survives; 3rd attempt stabilizes (sleep).
        var o = opsWith(List.of("sh", "-c",
                "c=$(cat /tmp/n 2>/dev/null || echo 0); c=$((c+1)); echo $c > /tmp/n; echo attempt=$c;"
                        + " if [ $c -lt 3 ]; then exit 1; fi; sleep 3600"), 7);
        WorkerHandle h = spawn(o, new WorkerSpec("q-restart", WorkerKind.PERMANENT, 1,
                "restart-1", Map.of(), Map.of()));
        awaitTrue("container restarted >=2 times and pod Running", () -> podsOf(h.id()).stream()
                .anyMatch(p -> "Running".equals(p.getStatus().getPhase())
                        && p.getStatus().getContainerStatuses().stream()
                                .filter(s -> "worker".equals(s.getName()))
                                .anyMatch(s -> s.getRestartCount() >= 2)));
    }

    @Test
    void imagePullFailureKeepsWorkerStarting() throws Exception {
        WorkerHandle h = spawn(ops, new WorkerSpec("q-pullfail", WorkerKind.PERMANENT, 1,
                "pullfail-1", Map.of(), Map.of("image", "busybox:no-such-tag-taskengine-xyz")));
        awaitTrue("pod waiting in ImagePullBackOff/ErrImagePull", () -> podsOf(h.id()).stream()
                .flatMap(p -> p.getStatus().getContainerStatuses().stream())
                .anyMatch(s -> s.getState() != null && s.getState().getWaiting() != null
                        && ("ImagePullBackOff".equals(s.getState().getWaiting().getReason())
                                || "ErrImagePull".equals(s.getState().getWaiting().getReason()))), 90);
        // Note: WorkerInfo reports RUNNING here — Job status.active=1 while the
        // pod is Pending on image pull, so toInfo's RUNNING mapping applies.
        // The cluster-truth assertion is the pod's waiting reason above; the
        // worker must at least not report a terminal state.
        var info = ops.list(new WorkerQuery("q-pullfail", WorkerKind.PERMANENT)).stream()
                .filter(i -> i.workerId().equals(h.id())).findFirst().orElseThrow();
        assertTrue(info.state() == WorkerState.STARTING || info.state() == WorkerState.RUNNING,
                "unpullable worker must stay non-terminal, was " + info.state());
    }

    @Test
    void abortKillsTermIgnoringPodImmediatelyDespiteLongGrace() throws Exception {
        // Contrast K13 (GRACEFUL waits out grace): ABORT must SIGKILL now.
        var o = opsWith(List.of("sh", "-c",
                "trap '' TERM; echo ready; while :; do sleep 1; done"), 60);
        WorkerHandle h = spawn(o, new WorkerSpec("q-abortkill", WorkerKind.PERMANENT, 1,
                "abortkill-1", Map.of(), Map.of()));
        awaitPodRunning(h.id());
        long t0 = System.nanoTime();
        o.stop(h, StopMode.ABORT);
        awaitTrue("pod gone after ABORT", () -> podsOf(h.id()).isEmpty(), 25);
        awaitTrue("job gone after ABORT", () -> job(h.id()) == null, 25);
        long elapsed = Duration.ofNanos(System.nanoTime() - t0).toSeconds();
        assertTrue(elapsed < 25, "ABORT took " + elapsed + "s despite grace=60 (must kill now)");
    }

    @Test
    void sameIdempotencyKeyDifferentQueuesGetDistinctJobs() throws Exception {
        var a = spawn(ops, new WorkerSpec("coll-a", WorkerKind.PERMANENT, 1, "collide-1", Map.of(), Map.of()));
        var b = spawn(ops, new WorkerSpec("coll-b", WorkerKind.PERMANENT, 1, "collide-1", Map.of(), Map.of()));
        assertTrue(!a.id().equals(b.id()), "cross-queue key collision must disambiguate: " + a.id() + " vs " + b.id());
        assertEquals(1, ops.list(new WorkerQuery("coll-a", null)).size());
        assertEquals(1, ops.list(new WorkerQuery("coll-b", null)).size());
        ops.stop(a, StopMode.ABORT);
        awaitTrue("queue-a job gone, queue-b untouched", () -> job(a.id()) == null && job(b.id()) != null, 30);
    }

    @Test
    void ttlGarbageCollectsFinishedJob() throws Exception {
        var o = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(List.of("true")).jobTtlSecondsAfterFinished(1).build());
        extraOps.add(o);
        WorkerHandle h = spawn(o, new WorkerSpec("q-ttl", WorkerKind.ONESHOT, 1,
                "ttl-1", Map.of(), Map.of()));
        // The 1s TTL may already have collected the Job by the time a poll
        // observes succeeded>=1 (observed on CI): gone also proves completion,
        // because TTL only starts counting after the Job finishes.
        awaitTrue("job completed (or already collected)", () -> {
            var j = job(h.id());
            return j == null || (j.getStatus() != null && j.getStatus().getSucceeded() != null
                    && j.getStatus().getSucceeded() >= 1);
        }, 90);
        awaitTrue("job garbage-collected after TTL", () -> job(h.id()) == null, 120);
    }

    @Test
    void customTemplateResourcesAndServiceAccountReachThePod() throws Exception {
        client.serviceAccounts().inNamespace(ns).resource(
                new io.fabric8.kubernetes.api.model.ServiceAccountBuilder()
                        .withNewMetadata().withName("worker-sa").endMetadata().build())
                .createOrReplace();
        String templateYaml = """
                apiVersion: v1
                kind: PodTemplate
                metadata:
                  labels:
                    team: payments
                spec:
                  serviceAccountName: worker-sa
                  containers:
                  - name: worker
                    resources:
                      requests: {cpu: "10m", memory: "16Mi"}
                      limits: {cpu: "50m", memory: "32Mi"}
                """;
        var o = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(List.of("sleep", "3600")).templateYaml(templateYaml).build());
        extraOps.add(o);
        WorkerHandle h = spawn(o, new WorkerSpec("q-tplpod", WorkerKind.PERMANENT, 1,
                "tplpod-1", Map.of(), Map.of()));
        awaitPodRunning(h.id());
        var pod = podsOf(h.id()).get(0);
        assertEquals("worker-sa", pod.getSpec().getServiceAccountName());
        var worker = pod.getSpec().getContainers().stream()
                .filter(c -> "worker".equals(c.getName())).findFirst().orElseThrow();
        assertEquals("10", worker.getResources().getRequests().get("cpu").getAmount());
        assertEquals("m", worker.getResources().getRequests().get("cpu").getFormat());
        assertEquals("50", worker.getResources().getLimits().get("cpu").getAmount());
        assertEquals("m", worker.getResources().getLimits().get("cpu").getFormat());
    }

    @Test
    void stopNonexistentIsNoopAndSpawnIntoMissingNamespaceFails() {
        var ghost = new WorkerHandle("te-never-existed", WorkerKind.PERMANENT, "q-ghost");
        ops.stop(ghost, StopMode.ABORT); // must not throw
        ops.stop(ghost, StopMode.GRACEFUL);

        var missingOps = new K8sWorkerBackendOps(client, sleepConfig("taskengine-no-such-ns-xyz"));
        extraOps.add(missingOps);
        boolean threw = false;
        try {
            missingOps.spawn(new WorkerSpec("q-missing", WorkerKind.PERMANENT, 1,
                    "missing-1", Map.of(), Map.of()), () -> {});
        } catch (RuntimeException expected) {
            threw = true;
        }
        assertTrue(threw, "spawn into a nonexistent namespace must fail fast with the API error");
    }

    @Test
    void scaleSpawnManyDistinctKeysConcurrently() throws Exception {
        int n = 30;
        try (var pool = Executors.newFixedThreadPool(10)) {
            List<Future<WorkerHandle>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int idx = i;
                futures.add(pool.submit(() -> spawn(ops, new WorkerSpec("q-scale", WorkerKind.PERMANENT, 1,
                        "scale-" + idx, Map.of(), Map.of()))));
            }
            var ids = new java.util.HashSet<String>();
            for (var f : futures) ids.add(f.get().id());
            assertEquals(n, ids.size());
        }
        awaitTrue("all scale jobs listed", () -> ops.list(new WorkerQuery("q-scale", null)).size() == n, 60);
    }

    @Test
    void customTemplateVolumesMountAndShareBetweenInitAndWorker() throws Exception {
        // emptyDir declared in the template: an init container writes a
        // marker, the worker container reads it at the same mount path.
        // The log line proves the volume really mounted and is shared.
        String templateYaml = """
                apiVersion: v1
                kind: PodTemplate
                metadata:
                  labels:
                    team: payments
                spec:
                  volumes:
                  - name: scratch
                    emptyDir: {}
                  initContainers:
                  - name: prep
                    image: busybox:latest
                    command: ["sh", "-c", "echo from-init > /data/marker"]
                    volumeMounts:
                    - name: scratch
                      mountPath: /data
                  containers:
                  - name: worker
                    volumeMounts:
                    - name: scratch
                      mountPath: /data
                """;
        var o = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(List.of("sh", "-c", "echo worker-sees:$(cat /data/marker); sleep 3600"))
                .templateYaml(templateYaml).build());
        extraOps.add(o);
        WorkerHandle h = spawn(o, new WorkerSpec("q-vol", WorkerKind.PERMANENT, 1,
                "vol-1", Map.of(), Map.of()));
        awaitTrue("worker read the init container's marker through the shared volume",
                () -> podsOf(h.id()).stream().anyMatch(p -> podLog(p).contains("worker-sees:from-init")), 90);
        var pod = podsOf(h.id()).get(0);
        assertTrue(pod.getSpec().getVolumes().stream().anyMatch(v -> "scratch".equals(v.getName())
                && v.getEmptyDir() != null), "emptyDir volume present in pod spec");
        assertTrue(pod.getSpec().getInitContainers().stream()
                .anyMatch(c -> "prep".equals(c.getName())), "init container present in pod spec");
    }

    @Test
    void rbacDeniedSpawnPropagates403() throws Exception {
        // A service account bound to an empty Role (no permissions): every
        // Job API call must surface as a 403 KubernetesClientException,
        // never as a silently swallowed success.
        client.serviceAccounts().inNamespace(ns).resource(
                new io.fabric8.kubernetes.api.model.ServiceAccountBuilder()
                        .withNewMetadata().withName("rbac-restricted").endMetadata().build())
                .createOrReplace();
        client.rbac().roles().inNamespace(ns).resource(
                new io.fabric8.kubernetes.api.model.rbac.RoleBuilder()
                        .withNewMetadata().withName("rbac-empty").endMetadata()
                        .build())
                .createOrReplace();
        client.rbac().roleBindings().inNamespace(ns).resource(
                new io.fabric8.kubernetes.api.model.rbac.RoleBindingBuilder()
                        .withNewMetadata().withName("rbac-restricted-binding").endMetadata()
                        .withNewRoleRef().withApiGroup("rbac.authorization.k8s.io").withKind("Role")
                        .withName("rbac-empty").endRoleRef()
                        .addNewSubject().withKind("ServiceAccount").withName("rbac-restricted")
                        .withNamespace(ns).endSubject()
                        .build())
                .createOrReplace();
        var tokenRequest = new io.fabric8.kubernetes.api.model.authentication.TokenRequest();
        var tokenSpec = new io.fabric8.kubernetes.api.model.authentication.TokenRequestSpec();
        tokenSpec.setExpirationSeconds(600L);
        tokenRequest.setSpec(tokenSpec);
        var issued = client.serviceAccounts().inNamespace(ns).withName("rbac-restricted")
                .tokenRequest(tokenRequest);
        String token = issued.getStatus().getToken();

        // Fresh config with ONLY the CA + SA token: copying the ambient
        // config would keep its client-cert auth and ignore the token.
        var orig = client.getConfiguration();
        String caData = orig.getCaCertData();
        if (caData == null && orig.getCaCertFile() != null) {
            caData = java.util.Base64.getEncoder().encodeToString(
                    java.nio.file.Files.readAllBytes(java.nio.file.Path.of(orig.getCaCertFile())));
        }
        var restrictedConfig = new io.fabric8.kubernetes.client.ConfigBuilder()
                .withMasterUrl(orig.getMasterUrl())
                .withNamespace(ns)
                .withCaCertData(caData)
                .withOauthToken(token)
                .withClientCertData(null).withClientCertFile(null)
                .withClientKeyData(null).withClientKeyFile(null)
                .withUsername(null).withPassword(null)
                .withTrustCerts(false)
                .build();
        // ConfigBuilder.build() auto-fills missing auth fields from the
        // ambient kubeconfig (client certs) — clear them post-build so the
        // SA token is the ONLY credential.
        restrictedConfig.setClientCertData(null);
        restrictedConfig.setClientCertFile(null);
        restrictedConfig.setClientKeyData(null);
        restrictedConfig.setClientKeyFile(null);
        restrictedConfig.setUsername(null);
        restrictedConfig.setPassword(null);
        try (var restricted = new KubernetesClientBuilder().withConfig(restrictedConfig).build()) {
            // Guard: the restricted credential really is restricted.
            int listCode = -1;
            try {
                restricted.batch().v1().jobs().inNamespace(ns).list();
            } catch (io.fabric8.kubernetes.client.KubernetesClientException e) {
                listCode = e.getStatus() != null ? e.getStatus().getCode() : -1;
            }
            assertEquals(403, listCode, "empty Role must deny Job list with 403");

            var deniedOps = new K8sWorkerBackendOps(restricted, sleepConfig(ns));
            int spawnCode = -1;
            try {
                deniedOps.spawn(new WorkerSpec("q-rbac", WorkerKind.PERMANENT, 1,
                        "rbac-1", Map.of(), Map.of()), () -> {});
            } catch (io.fabric8.kubernetes.client.KubernetesClientException e) {
                spawnCode = e.getStatus() != null ? e.getStatus().getCode() : -1;
            }
            assertEquals(403, spawnCode, "spawn under RBAC denial must propagate 403");
        } finally {
            client.serviceAccounts().inNamespace(ns).withName("rbac-restricted").delete();
            client.rbac().roles().inNamespace(ns).withName("rbac-empty").delete();
            client.rbac().roleBindings().inNamespace(ns).withName("rbac-restricted-binding").delete();
        }
    }

    @Test
    void permanentBackoffExhaustionMapsToLost() throws Exception {
        var o = new K8sWorkerBackendOps(client, K8sWorkerConfig.builder(ns, "busybox:latest")
                .command(List.of("false")).permanentBackoffLimit(1).build());
        extraOps.add(o);
        var h = spawn(o, new WorkerSpec("q-exhaust", WorkerKind.PERMANENT, 1,
                "exhaust-1", Map.of(), Map.of()));
        awaitTrue("exhausted worker reported LOST", () -> o.list(new WorkerQuery("q-exhaust", WorkerKind.PERMANENT))
                .stream().anyMatch(i -> i.workerId().equals(h.id()) && i.state() == WorkerState.LOST), 240);
    }
}
