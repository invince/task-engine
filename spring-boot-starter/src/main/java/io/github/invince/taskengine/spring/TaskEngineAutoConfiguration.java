package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.NoOpWorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisSentinelPool;
import redis.clients.jedis.util.Pool;

/**
 * Spring assembly entry point: builds the EngineManager singleton bean,
 * adopting user-supplied TaskEngine beans and creating configured engines
 * (local by default; redis when the task-redis module is on the classpath).
 */
@AutoConfiguration
@EnableConfigurationProperties(TaskEngineProperties.class)
public class TaskEngineAutoConfiguration {

    @Bean(initMethod = "startAll", destroyMethod = "close")
    public EngineManager engineManager(TaskEngineProperties props, ApplicationContext ctx,
                                        ObjectProvider<MeterRegistry> meterRegistry) {
        EngineManager.Builder builder = EngineManager.builder()
                .exitWhenQuiesced(props.getManager().isExitWhenQuiesced())
                .exitHandler(() -> System.exit(0));

        // Adopt pre-built TaskEngine beans first (advanced users).
        ctx.getBeansOfType(TaskEngine.class).values().forEach(e -> builder.engine(e.name(), e));

        @SuppressWarnings("rawtypes") Collection<TaskType<?, ?>> allTypes =
                (Collection) ctx.getBeansOfType(TaskType.class).values();

        Pool<?> sharedPool = null;
        for (var entry : props.getEngines().entrySet()) {
            String name = entry.getKey();
            TaskEngineProperties.Engine cfg = entry.getValue();
            EngineConfig config = toConfig(name, cfg);
            HandlerRegistry registry = registryFor(cfg, allTypes);
            String backendKind = cfg.getBackend() == null ? "local" : cfg.getBackend();
            switch (backendKind) {
                case "local" -> builder.engine(name, LocalTaskEngines.local(config, registry,
                        new LocalWorkerBackendOps(), metricsHooks(meterRegistry, config)));
                case "redis" -> {
                    if (sharedPool == null) {
                        sharedPool = createPool(props.getRedis());
                        builder.sharedResource(sharedPool);
                    }
                    builder.engine(name, buildRedisEngine(sharedPool, props.getRedis(), config, registry, cfg, meterRegistry));
                }
                default -> throw new IllegalStateException("unknown taskengine backend: " + backendKind);
            }
        }
        var manager = builder.build();
        if (props.getManager().isExitWhenQuiesced()) {
            var timeout = props.getManager().getExitTimeout() == null
                    ? java.time.Duration.ofMinutes(5) : props.getManager().getExitTimeout();
            var watcher = new Thread(() -> manager.runUntilQuiesced(timeout), "taskengine-quiesce-watch");
            watcher.setDaemon(true);
            watcher.start();
        }
        return manager;
    }

    private TaskEngine buildRedisEngine(Pool<?> pool, TaskEngineProperties.Redis redisProps,
                                        EngineConfig config, HandlerRegistry registry,
                                        TaskEngineProperties.Engine cfg,
                                        ObjectProvider<MeterRegistry> meterRegistry) {
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = new HashMap<>();
        Map<String, Class<?>> resultTypes = new HashMap<>();
        for (String id : registry.typeIds()) {
            TaskType<?, ?> t = registry.get(id);
            inputTypes.put(id, t.inputType());
            resultTypes.put(id, t.resultType());
        }
        RedisBackendConfig redisConfig = RedisBackendConfig.builder(config.queue())
                .visibilityTimeout(config.visibilityTimeout())
                .waitReplicas(redisProps.getWaitReplicas())
                .waitTimeoutMs(redisProps.getWaitTimeoutMs())
                .schedulerEnabled(config.schedulerEnabled())
                .build();
        @SuppressWarnings("unchecked")
        var taskOps = new RedisTaskBackendOps((Pool<redis.clients.jedis.Jedis>) pool, codec,
                inputTypes, resultTypes, redisConfig);
        WorkerBackendOps workerOps = switch (cfg.getWorker() == null ? "local" : cfg.getWorker()) {
            case "local" -> new LocalWorkerBackendOps();
            case "none" -> new NoOpWorkerBackendOps();
            case "k8s" -> throw new IllegalStateException(
                    "k8s worker backend is not wired by the starter yet; add task-engine-worker-k8s and assemble manually");
            default -> throw new IllegalStateException("unknown worker backend: " + cfg.getWorker());
        };
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps);
        return TaskEngines.of(backend, config, registry, codec, metricsHooks(meterRegistry, config));
    }

    private Pool<?> createPool(TaskEngineProperties.Redis redisProps) {
        JedisClientConfig clientConfig = redisProps.getPassword() == null || redisProps.getPassword().isBlank()
                ? DefaultJedisClientConfig.builder().build()
                : DefaultJedisClientConfig.builder().password(redisProps.getPassword()).build();
        if (redisProps.getMasterName() != null && !redisProps.getSentinels().isEmpty()) {
            Set<HostAndPort> sentinels = new HashSet<>();
            for (String s : redisProps.getSentinels()) {
                String[] parts = s.split(":", 2);
                sentinels.add(new HostAndPort(parts[0], Integer.parseInt(parts[1])));
            }
            return new JedisSentinelPool(redisProps.getMasterName(), sentinels, clientConfig, clientConfig);
        }
        return new JedisPool(redisProps.getHost(), redisProps.getPort());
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

    private List<TaskLifecycle> metricsHooks(ObjectProvider<MeterRegistry> meterRegistry, EngineConfig config) {
        var registry = meterRegistry.getIfAvailable();
        return registry == null ? List.of()
                : List.of(new MetricsLifecycle(registry, config.queue(), config.role().name()));
    }

    @Bean
    public TaskEngineHealthIndicator taskEngineHealthIndicator(EngineManager manager) {
        return new TaskEngineHealthIndicator(manager);
    }

    @Bean
    public TaskEngineMeterBinder taskEngineMeterBinder(EngineManager manager) {
        return new TaskEngineMeterBinder(manager);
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
