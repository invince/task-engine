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
        // Grace is governed by the pod spec's terminationGracePeriodSeconds (set at spawn);
        // deleting the Job cascades SIGTERM to the pod and lets it drain within that window.
        client.batch().v1().jobs().inNamespace(namespace).withName(name).delete();
    }

    @Override
    public List<Job> listJobs(Map<String, String> labels) {
        return client.batch().v1().jobs().inNamespace(namespace).withLabels(labels).list().getItems();
    }
}
