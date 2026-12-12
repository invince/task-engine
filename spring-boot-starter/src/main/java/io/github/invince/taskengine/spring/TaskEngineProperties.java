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

    @Getter
    @Setter
    public static class Manager {
        private boolean exitWhenQuiesced;
        public boolean isExitWhenQuiesced() { return exitWhenQuiesced; }
    }

    @Getter
    @Setter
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
    }
}
