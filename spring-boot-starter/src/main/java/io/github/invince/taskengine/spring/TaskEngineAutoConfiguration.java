package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.task.local.LocalTaskBackendOps;
import io.github.invince.taskengine.task.local.LocalCodec;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;
import java.util.Collection;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

/**
 * Spring assembly entry point: builds the EngineManager singleton bean,
 * adopting user-supplied TaskEngine beans and creating configured local
 * engines from properties. Core itself stays framework-free.
 */
@AutoConfiguration
@EnableConfigurationProperties(TaskEngineProperties.class)
public class TaskEngineAutoConfiguration {

    @Bean(initMethod = "startAll", destroyMethod = "close")
    public EngineManager engineManager(TaskEngineProperties props, ApplicationContext ctx) {
        EngineManager.Builder builder = EngineManager.builder()
                .exitWhenQuiesced(props.getManager().isExitWhenQuiesced())
                .exitHandler(() -> System.exit(0));

        // Adopt pre-built TaskEngine beans first (advanced users).
        ctx.getBeansOfType(TaskEngine.class).values().forEach(e -> builder.engine(e.name(), e));

        // Build configured engines that were not supplied as beans.
        @SuppressWarnings("rawtypes") Collection<TaskType<?, ?>> allTypes =
                (Collection) ctx.getBeansOfType(TaskType.class).values();
        props.getEngines().forEach((name, cfg) -> {
            EngineConfig config = toConfig(name, cfg);
            HandlerRegistry registry = registryFor(cfg, allTypes);
            switch (cfg.getBackend() == null ? "local" : cfg.getBackend()) {
                case "local" -> builder.engine(name, TaskEngines.of(
                        new StandardEngineBackendFactory().of(
                                new LocalTaskBackendOps(config.queue(), config.visibilityTimeout()),
                                new io.github.invince.taskengine.worker.local.LocalWorkerBackendOps()),
                        config, registry, new LocalCodec()));
                case "redis" -> throw new IllegalStateException(
                        "redis backend is not available in this build yet (module task-engine-task-redis)");
                default -> throw new IllegalStateException("unknown taskengine backend: " + cfg.getBackend());
            }
        });
        return builder.build();
    }

    private EngineConfig toConfig(String name, TaskEngineProperties.Engine cfg) {
        EngineConfig.Builder b = EngineConfig.builder()
                .queue(cfg.getQueue() != null ? cfg.getQueue() : name)
                .role(Role.valueOf(cfg.getRole() == null ? "FULL" : cfg.getRole()))
                .spawnMode(SpawnMode.valueOf(cfg.getSpawnMode() == null ? "EAGER" : cfg.getSpawnMode()))
                .defaultWorkerKind(WorkerKind.valueOf(
                        cfg.getDefaultWorkerKind() == null ? "PERMANENT" : cfg.getDefaultWorkerKind()))
                .concurrency(cfg.getConcurrency());
        if (cfg.getClaimTimeout() != null) b.claimTimeout(cfg.getClaimTimeout());
        if (cfg.getVisibilityTimeout() != null) b.visibilityTimeout(cfg.getVisibilityTimeout());
        if (cfg.getRetention() != null) b.defaultForkRetention(cfg.getRetention());
        return b.build();
    }

    private HandlerRegistry registryFor(TaskEngineProperties.Engine cfg,
                                        Collection<TaskType<?, ?>> allTypes) {
        HandlerRegistry.Builder b = HandlerRegistry.builder();
        for (TaskType<?, ?> t : allTypes) {
            if (cfg.getTypes() == null || cfg.getTypes().isEmpty() || cfg.getTypes().contains(t.id())) {
                b.register(t);
            }
        }
        return b.build();
    }
}
