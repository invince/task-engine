package io.github.invince.taskengine.worker.k8s;

import io.github.invince.taskengine.spi.WorkerQuery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobStatus;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerSpec;
import io.github.invince.taskengine.model.WorkerState;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class K8sWorkerBackendOpsTest {

    static final class FakeJobApi implements JobApi {
        final Map<String, Job> jobs = new HashMap<>();
        final Map<String, Long> deletions = new HashMap<>();

        @Override public Job createJob(Job job) {
            String name = job.getMetadata().getName();
            return jobs.computeIfAbsent(name, n -> job);
        }
        @Override public Job getJob(String name) { return jobs.get(name); }
        @Override public void deleteJob(String name, long gracePeriodSeconds) {
            jobs.remove(name);
            deletions.put(name, gracePeriodSeconds);
        }
        @Override public List<Job> listJobs(Map<String, String> labels) {
            return jobs.values().stream()
                    .filter(j -> j.getMetadata().getLabels() != null
                            && j.getMetadata().getLabels().entrySet().containsAll(labels.entrySet()))
                    .toList();
        }
    }

    private K8sWorkerBackendOps backend(FakeJobApi api) {
        return new K8sWorkerBackendOps(api,
                K8sWorkerConfig.defaults("workers", "example/worker:latest"));
    }

    private WorkerSpec spec(WorkerKind kind, String idem) {
        return new WorkerSpec("orders", kind, 1, idem, Map.of(), Map.of());
    }

    @Test
    void spawnIsIdempotentAndBuildsOneWorkerJob() {
        FakeJobApi api = new FakeJobApi();
        var ops = backend(api);
        var h1 = ops.spawn(spec(WorkerKind.ONESHOT, "orders@inst#7"), () -> {});
        var h2 = ops.spawn(spec(WorkerKind.ONESHOT, "orders@inst#7"), () -> {});
        assertEquals(h1, h2);
        assertEquals(1, api.jobs.size());
        Job job = api.jobs.get(h1.id());
        assertNotNull(job);
        assertEquals(1, job.getSpec().getCompletions());
        assertEquals(1, job.getSpec().getParallelism());
        assertEquals(0, job.getSpec().getBackoffLimit());
        var container = job.getSpec().getTemplate().getSpec().getContainers().get(0);
        assertEquals("example/worker:latest", container.getImage());
        assertTrue(container.getEnv().stream().anyMatch(e -> "TASKENGINE_QUEUE".equals(e.getName())));
        assertEquals("orders", job.getMetadata().getLabels().get("iw2-queue"));
    }

    @Test
    void sameIdempotencyKeyDifferentQueueGetsDisambiguatedJob() {
        FakeJobApi api = new FakeJobApi();
        var ops = backend(api);
        var a = ops.spawn(new WorkerSpec("queue-a", WorkerKind.PERMANENT, 1, "shared-key", Map.of(), Map.of()), () -> {});
        var b = ops.spawn(new WorkerSpec("queue-b", WorkerKind.PERMANENT, 1, "shared-key", Map.of(), Map.of()), () -> {});
        assertNotNull(a);
        org.junit.jupiter.api.Assertions.assertNotEquals(a.id(), b.id());
        assertEquals(2, api.jobs.size());
        assertEquals(1, ops.list(new WorkerQuery("queue-a", null)).size());
        assertEquals(1, ops.list(new WorkerQuery("queue-b", null)).size());
        assertEquals("queue-b", ops.list(new WorkerQuery("queue-b", null)).get(0).queue());
        // Re-spawn of the second queue remains idempotent on the disambiguated name.
        var b2 = ops.spawn(new WorkerSpec("queue-b", WorkerKind.PERMANENT, 1, "shared-key", Map.of(), Map.of()), () -> {});
        assertEquals(b, b2);
        assertEquals(2, api.jobs.size());
    }

    @Test
    void stopDeletesExactJobOnly() {
        FakeJobApi api = new FakeJobApi();
        var ops = backend(api);
        var a = ops.spawn(spec(WorkerKind.PERMANENT, "orders@inst#1"), () -> {});
        var b = ops.spawn(spec(WorkerKind.PERMANENT, "orders@inst#2"), () -> {});
        ops.stop(a, StopMode.GRACEFUL);
        assertEquals(1, api.jobs.size());
        assertTrue(api.jobs.containsKey(b.id()));
        assertEquals(60L, api.deletions.get(a.id()));
    }

    @Test
    void listAndStatsMapJobStatus() {
        FakeJobApi api = new FakeJobApi();
        var ops = backend(api);
        var h = ops.spawn(spec(WorkerKind.ONESHOT, "orders@inst#9"), () -> {});
        Job job = api.jobs.get(h.id());
        job.setStatus(new JobStatus());
        job.getStatus().setActive(1);
        var infos = ops.list(new WorkerQuery("orders", WorkerKind.ONESHOT));
        assertEquals(1, infos.size());
        assertEquals(WorkerState.RUNNING, infos.get(0).state());
        var stats = ops.stats("orders");
        assertEquals(1, stats.running());
        assertEquals(1, stats.actual());
    }
}
