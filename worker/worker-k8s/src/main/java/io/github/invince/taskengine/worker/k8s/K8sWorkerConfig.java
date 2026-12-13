package io.github.invince.taskengine.worker.k8s;

import io.fabric8.kubernetes.client.KubernetesClient;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Kubernetes provisioning settings (namespace + worker image/template defaults).
 *
 * <p>Template extensibility: by default the Job pod template is built
 * programmatically (see {@code K8sWorkerBackendOps}). Setting
 * {@code templateYaml} — a PodTemplateSpec in YAML/JSON, typically loaded
 * from a ConfigMap via {@link #loadTemplateFromConfigMap} (the v1 mode) —
 * makes the backend start from that template and overlay queue/kind/id env,
 * labels and the worker container identity on top. Resources, volumes,
 * affinity, tolerations, serviceAccount, extra/init containers and template
 * env (as defaults) all come from the template.
 */
public record K8sWorkerConfig(
        String namespace,
        String image,
        List<String> command,
        Map<String, String> env,
        long jobTtlSecondsAfterFinished,
        long terminationGracePeriodSeconds,
        String templateYaml,
        int permanentBackoffLimit) {

    public K8sWorkerConfig {
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(image, "image");
        command = command == null ? List.of() : List.copyOf(command);
        env = env == null ? Map.of() : Map.copyOf(env);
        if (jobTtlSecondsAfterFinished < 0) jobTtlSecondsAfterFinished = 3600;
        if (terminationGracePeriodSeconds <= 0) terminationGracePeriodSeconds = 60;
        if (permanentBackoffLimit < 0) permanentBackoffLimit = 6;
    }

    /** Backwards-compatible constructor (no custom template, default permanent backoffLimit 6). */
    public K8sWorkerConfig(String namespace, String image, List<String> command, Map<String, String> env,
                           long jobTtlSecondsAfterFinished, long terminationGracePeriodSeconds) {
        this(namespace, image, command, env, jobTtlSecondsAfterFinished, terminationGracePeriodSeconds, null, 6);
    }

    public static K8sWorkerConfig defaults(String namespace, String image) {
        return new K8sWorkerConfig(namespace, image, List.of(), Map.of(), 3600, 60, null, 6);
    }

    /** Reads a PodTemplateSpec YAML/JSON document from a ConfigMap data key (v1-style self-loading). */
    public static String loadTemplateFromConfigMap(KubernetesClient client, String namespace,
                                                   String configMapName, String key) {
        Objects.requireNonNull(client, "client");
        var cm = client.configMaps().inNamespace(namespace).withName(configMapName).get();
        if (cm == null || cm.getData() == null || cm.getData().get(key) == null) {
            throw new IllegalArgumentException("ConfigMap " + namespace + "/" + configMapName
                    + " has no data[" + key + "] template");
        }
        return cm.getData().get(key);
    }

    public static Builder builder(String namespace, String image) { return new Builder(namespace, image); }

    public static final class Builder {
        private final String namespace;
        private final String image;
        private List<String> command = List.of();
        private Map<String, String> env = Map.of();
        private long ttl = 3600;
        private long grace = 60;
        private String templateYaml;
        private int permanentBackoffLimit = 6;

        private Builder(String namespace, String image) { this.namespace = namespace; this.image = image; }
        public Builder command(List<String> c) { command = c; return this; }
        public Builder env(Map<String, String> e) { env = e; return this; }
        public Builder jobTtlSecondsAfterFinished(long v) { ttl = v; return this; }
        public Builder terminationGracePeriodSeconds(long v) { grace = v; return this; }
        /** PodTemplateSpec YAML/JSON used as the base template for every spawned Job. */
        public Builder templateYaml(String yaml) { templateYaml = yaml; return this; }
        /** Loads the template from a ConfigMap data key at build time (v1-style). */
        public Builder templateFromConfigMap(KubernetesClient client, String namespace, String configMapName, String key) {
            templateYaml = loadTemplateFromConfigMap(client, namespace, configMapName, key);
            return this;
        }
        /** Job backoffLimit for PERMANENT workers (ONESHOT always 0). Default 6 (the K8s default). */
        public Builder permanentBackoffLimit(int v) { permanentBackoffLimit = v; return this; }
        public K8sWorkerConfig build() {
            return new K8sWorkerConfig(namespace, image, command, env, ttl, grace, templateYaml, permanentBackoffLimit);
        }
    }
}
