package io.github.invince.taskengine.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** YAML binding under {@code taskengine.*} (see docs/01 §5.3 for the assembly model). */
@Getter
@Setter
@ConfigurationProperties(prefix = "taskengine")
public class TaskEngineProperties {
    private Map<String, Engine> engines = new LinkedHashMap<>();
    private Manager manager = new Manager();
    private Redis redis = new Redis();
    private K8s k8s = new K8s();

    @Getter
    @Setter
    public static class Manager {
        private boolean exitWhenQuiesced;
        /** How long the quiescence watcher waits before giving up (only used when exitWhenQuiesced). */
        private Duration exitTimeout = Duration.ofMinutes(5);
        public boolean isExitWhenQuiesced() { return exitWhenQuiesced; }
    }

    /** Redis connection settings (shared by all engines using backend=redis). */
    @Getter
    @Setter
    public static class Redis {
        /** Sentinel master name; when null, standalone host/port are used. */
        private String masterName;
        private List<String> sentinels = List.of();
        private String host = "127.0.0.1";
        private int port = 6379;
        private String password;
        private long waitReplicas = 1;
        private long waitTimeoutMs = 1000;
    }

    /** Kubernetes worker backend settings (used when an engine sets worker: k8s). */
    @Getter
    @Setter
    public static class K8s {
        private String namespace = "default";
        /** Worker pod image (required for worker: k8s). */
        private String image;
        private List<String> command = List.of();
        private Map<String, String> env = new LinkedHashMap<>();
        private String templateConfigMap;
        private String templateKey = "pod-template.yaml";
        private String templateYaml;
        private long ttlSecondsAfterFinished = 3600;
        private long terminationGracePeriodSeconds = 60;
        private int permanentBackoffLimit = 6;
    }

    @Getter
    @Setter
    public static class Engine {
        private String queue;
        private String backend = "local";
        private String worker = "local";
        private String role = "FULL";
        private String spawnMode = "EAGER";
        private String defaultWorkerKind = "PERMANENT";
        private int concurrency = 4;
        private Duration claimTimeout;
        private Duration visibilityTimeout;
        private Duration retention;
        private List<String> types;
    }
}
