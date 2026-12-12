package io.github.invince.taskengine.worker.k8s;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Kubernetes provisioning settings (namespace + worker image/template defaults). */
public record K8sWorkerConfig(
        String namespace,
        String image,
        List<String> command,
        Map<String, String> env,
        long jobTtlSecondsAfterFinished,
        long terminationGracePeriodSeconds) {

    public K8sWorkerConfig {
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(image, "image");
        command = command == null ? List.of() : List.copyOf(command);
        env = env == null ? Map.of() : Map.copyOf(env);
        if (jobTtlSecondsAfterFinished < 0) jobTtlSecondsAfterFinished = 3600;
        if (terminationGracePeriodSeconds <= 0) terminationGracePeriodSeconds = 60;
    }

    public static K8sWorkerConfig defaults(String namespace, String image) {
        return new K8sWorkerConfig(namespace, image, List.of(), Map.of(), 3600, 60);
    }

    public static Builder builder(String namespace, String image) { return new Builder(namespace, image); }

    public static final class Builder {
        private final String namespace;
        private final String image;
        private List<String> command = List.of();
        private Map<String, String> env = Map.of();
        private long ttl = 3600;
        private long grace = 60;

        private Builder(String namespace, String image) { this.namespace = namespace; this.image = image; }
        public Builder command(List<String> c) { command = c; return this; }
        public Builder env(Map<String, String> e) { env = e; return this; }
        public Builder jobTtlSecondsAfterFinished(long v) { ttl = v; return this; }
        public Builder terminationGracePeriodSeconds(long v) { grace = v; return this; }
        public K8sWorkerConfig build() { return new K8sWorkerConfig(namespace, image, command, env, ttl, grace); }
    }
}
