package io.github.invince.taskengine.worker.k8s;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class K8sTemplateAndRestartTest {

    private static final String TEMPLATE = """
            apiVersion: v1
            kind: PodTemplate
            metadata:
              labels:
                team: payments
                iw2-queue: template-queue
              annotations:
                note: from-template
            spec:
              serviceAccountName: worker-sa
              nodeSelector:
                pool: compute
              containers:
              - name: worker
                image: template/image:0
                env:
                - {name: FROM_TEMPLATE, value: t}
                - {name: TASKENGINE_QUEUE, value: wrong}
                resources:
                  requests: {cpu: "250m", memory: "512Mi"}
              - name: sidecar
                image: sidecar:1
            """;

    @Test
    void permanentRestartsOnFailureOneshotNever() {
        var api = new K8sWorkerBackendOpsTest.FakeJobApi();
        var ops = new K8sWorkerBackendOps(api, K8sWorkerConfig.builder("ns", "img").permanentBackoffLimit(3).build());
        ops.spawn(new WorkerSpec("q", WorkerKind.PERMANENT, 1, "p1", Map.of(), Map.of()), () -> {});
        ops.spawn(new WorkerSpec("q", WorkerKind.ONESHOT, 1, "o1", Map.of(), Map.of()), () -> {});
        Job perm = api.jobs.get("te-p1");
        Job one = api.jobs.get("te-o1");
        assertEquals("OnFailure", perm.getSpec().getTemplate().getSpec().getRestartPolicy());
        assertEquals(3, perm.getSpec().getBackoffLimit());
        assertEquals("Never", one.getSpec().getTemplate().getSpec().getRestartPolicy());
        assertEquals(0, one.getSpec().getBackoffLimit());
    }

    @Test
    void customTemplateMergedOurIdentityWins() {
        var api = new K8sWorkerBackendOpsTest.FakeJobApi();
        var config = K8sWorkerConfig.builder("ns", "img:2").templateYaml(TEMPLATE).build();
        var ops = new K8sWorkerBackendOps(api, config);
        ops.spawn(new WorkerSpec("orders", WorkerKind.ONESHOT, 1, "t1", Map.of(), Map.of("CUSTOM", "1")), () -> {});
        Job job = api.jobs.get("te-t1");
        var podSpec = job.getSpec().getTemplate().getSpec();
        assertEquals("worker-sa", podSpec.getServiceAccountName());
        assertEquals("compute", podSpec.getNodeSelector().get("pool"));
        assertEquals(2, podSpec.getContainers().size(), "worker + sidecar");
        var worker = podSpec.getContainers().stream().filter(c -> c.getName().equals("worker")).findFirst().orElseThrow();
        assertEquals("img:2", worker.getImage(), "config image wins over template image");
        assertTrue(worker.getEnv().stream().anyMatch(e -> e.getName().equals("FROM_TEMPLATE")));
        assertTrue(worker.getEnv().stream().anyMatch(e -> e.getName().equals("TASKENGINE_QUEUE") && e.getValue().equals("orders")),
                "our env wins over template env");
        assertTrue(worker.getEnv().stream().anyMatch(e -> e.getName().equals("CUSTOM")));
        assertEquals("512", worker.getResources().getRequests().get("memory").getAmount()); assertEquals("Mi", worker.getResources().getRequests().get("memory").getFormat());
        assertEquals("payments", job.getMetadata().getLabels().get("team"));
        assertEquals("orders", job.getMetadata().getLabels().get("iw2-queue"), "our label wins");
        assertEquals("from-template", job.getMetadata().getAnnotations().get("note"));
    }

    @Test
    void failedJobIsLostNotStarting() {
        var api = new K8sWorkerBackendOpsTest.FakeJobApi();
        var ops = new K8sWorkerBackendOps(api, K8sWorkerConfig.defaults("ns", "img"));
        ops.spawn(new WorkerSpec("q", WorkerKind.PERMANENT, 1, "f1", Map.of(), Map.of()), () -> {});
        Job job = api.jobs.get("te-f1");
        var status = new io.fabric8.kubernetes.api.model.batch.v1.JobStatus();
        status.setFailed(1);
        job.setStatus(status);
        var infos = ops.list(new WorkerQuery("q", WorkerKind.PERMANENT));
        assertEquals(1, infos.size());
        assertEquals("LOST", infos.get(0).state().name());
    }

    @Test
    void configMapTemplateLoadingParsesKey() {
        // loadTemplateFromConfigMap needs a real client; covered against a
        // fake HTTP server in-cluster. Here we just pin builder wiring.
        var c = K8sWorkerConfig.builder("ns", "img").templateYaml(TEMPLATE).permanentBackoffLimit(9).build();
        assertEquals(TEMPLATE, c.templateYaml());
        assertEquals(9, c.permanentBackoffLimit());
        assertEquals(6, K8sWorkerConfig.defaults("ns", "i").permanentBackoffLimit());
        assertEquals(List.of(), K8sWorkerConfig.defaults("ns", "i").command());
    }
}
