package io.github.invince.taskengine.worker.k8s;

import io.fabric8.kubernetes.api.model.batch.v1.Job;
import java.util.List;
import java.util.Map;

/**
 * Minimal Kubernetes operations needed by the backend, isolated for
 * fake-based unit tests. The fabric8 implementation is {@link Fabric8JobApi}.
 */
interface JobApi {
    /** Creates the job, or returns the existing one when the name already exists (idempotent spawn). */
    Job createJob(Job job);

    /** Returns the job or null when absent. */
    Job getJob(String name);

    /**
     * Deletes the job. {@code gracePeriodSeconds == 0} means ABORT: pods are
     * killed immediately (grace-0 pod deletion). Positive values mean
     * GRACEFUL: the Job deletion cascades SIGTERM and the pod drains within
     * its spec terminationGracePeriodSeconds before being killed.
     */
    void deleteJob(String name, long gracePeriodSeconds);

    /** Lists jobs matching all given labels. */
    List<Job> listJobs(Map<String, String> labels);
}
