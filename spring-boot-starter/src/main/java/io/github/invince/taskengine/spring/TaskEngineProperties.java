package io.github.invince.taskengine.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** YAML binding under {@code taskengine.*} (see docs/01 §5.3 for the assembly model). */
@ConfigurationProperties(prefix = "taskengine")
public class TaskEngineProperties {
    private Map<String, Engine> engines = new LinkedHashMap<>();
    private Manager manager = new Manager();

    public Map<String, Engine> getEngines() { return engines; }
    public void setEngines(Map<String, Engine> engines) { this.engines = engines; }
    public Manager getManager() { return manager; }
    public void setManager(Manager manager) { this.manager = manager; }

    public static class Manager {
        private boolean exitWhenQuiesced;
        public boolean isExitWhenQuiesced() { return exitWhenQuiesced; }
        public void setExitWhenQuiesced(boolean v) { this.exitWhenQuiesced = v; }
    }

    public static class Engine {
        private String queue;
        private String backend = "local";
        private String role = "FULL";
        private String spawnMode = "EAGER";
        private String defaultWorkerKind = "PERMANENT";
        private int concurrency = 4;
        private Duration claimTimeout;
        private Duration visibilityTimeout;
        private Duration retention;
        private List<String> types;

        public String getQueue() { return queue; }
        public void setQueue(String queue) { this.queue = queue; }
        public String getBackend() { return backend; }
        public void setBackend(String backend) { this.backend = backend; }
        public String getRole() { return role; }
        public void setRole(String role) { this.role = role; }
        public String getSpawnMode() { return spawnMode; }
        public void setSpawnMode(String spawnMode) { this.spawnMode = spawnMode; }
        public String getDefaultWorkerKind() { return defaultWorkerKind; }
        public void setDefaultWorkerKind(String k) { this.defaultWorkerKind = k; }
        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int concurrency) { this.concurrency = concurrency; }
        public Duration getClaimTimeout() { return claimTimeout; }
        public void setClaimTimeout(Duration d) { this.claimTimeout = d; }
        public Duration getVisibilityTimeout() { return visibilityTimeout; }
        public void setVisibilityTimeout(Duration d) { this.visibilityTimeout = d; }
        public Duration getRetention() { return retention; }
        public void setRetention(Duration d) { this.retention = d; }
        public List<String> getTypes() { return types; }
        public void setTypes(List<String> types) { this.types = types; }
    }
}
