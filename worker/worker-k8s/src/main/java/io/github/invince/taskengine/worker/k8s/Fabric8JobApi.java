package io.github.invince.taskengine.worker.k8s;

import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import java.util.List;
import java.util.Map;

/** {@link JobApi} backed by the fabric8 Kubernetes client. */
final class Fabric8JobApi implements JobApi {
    private final KubernetesClient client;
    private final String namespace;

    Fabric8JobApi(KubernetesClient client, String namespace) {
        this.client = client;
        this.namespace = namespace;
    }

    @Override
    public Job createJob(Job job) {
        try {
            return client.batch().v1().jobs().inNamespace(namespace).resource(job).create();
        } catch (KubernetesClientException e) {
            if (e.getStatus() != null && e.getStatus().getCode() == 409) {
                return getJob(job.getMetadata().getName());
            }
            throw e;
        }
    }

    @Override
    public Job getJob(String name) {
        return client.batch().v1().jobs().inNamespace(namespace).withName(name).get();
    }

    @Override
    public void deleteJob(String name, long gracePeriodSeconds) {
        if (gracePeriodSeconds == 0) {
            // ABORT: kill pods immediately (grace 0 -> SIGKILL) instead of
            // letting them drain for the pod spec's terminationGracePeriodSeconds.
            // fabric8's Deletable has no grace-period delete, so issue the
            // raw DELETE with a grace-0 DeleteOptions body via the client's
            // HTTP layer (auth interceptors apply as usual).
            for (var pod : client.pods().inNamespace(namespace).withLabel("job-name", name).list().getItems()) {
                deletePodGrace0(pod.getMetadata().getName());
            }
        }
        // GRACEFUL (grace > 0): deleting the Job cascades SIGTERM to the pod
        // and lets it drain within the pod spec's terminationGracePeriodSeconds.
        client.batch().v1().jobs().inNamespace(namespace).withName(name).delete();
    }

    private void deletePodGrace0(String podName) {
        try {
            String master = client.getConfiguration().getMasterUrl();
            String url = master + (master.endsWith("/") ? "" : "/")
                    + "api/v1/namespaces/" + namespace + "/pods/" + podName;
            var request = client.getHttpClient().newHttpRequestBuilder()
                    .url(new java.net.URL(url))
                    .delete("application/json",
                            "{\"kind\":\"DeleteOptions\",\"apiVersion\":\"v1\",\"gracePeriodSeconds\":0}")
                    .header("Accept", "application/json")
                    .build();
            client.getHttpClient().sendAsync(request, String.class).get(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // pod may already be gone; Job deletion above is the backstop
        }
    }

    @Override
    public List<Job> listJobs(Map<String, String> labels) {
        return client.batch().v1().jobs().inNamespace(namespace).withLabels(labels).list().getItems();
    }
}
