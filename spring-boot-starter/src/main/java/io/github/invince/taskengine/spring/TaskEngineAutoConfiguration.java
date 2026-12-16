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
import io.github.invince.taskengine.worker.k8s.K8sWorkerBackendOps;
import io.github.invince.taskengine.worker.k8s.K8sWorkerConfig;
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
import io.fabric8.kubernetes.client.KubernetesClient;
import io.opentelemetry.api.OpenTelemetry;
import redis.clients.jedis.util.Pool;

/**
 * Spring assembly entry point: builds the EngineManager singleton bean,
 * adopting user-supplied TaskEngine beans and creating configured engines
 * (local by default; redis when the task-redis module is on the classpath;
 * worker backend local/none/k8s per engine, k8s requiring worker-k8s on the
 * runtime classpath and a KubernetesClient bean).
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
                        workerOps(cfg, props, ctx), hooks(ctx, meterRegistry, config)));
                case "redis" -> {
                    if (sharedPool == null) {
                        sharedPool = createPool(props.getRedis());
                        builder.sharedResource(sharedPool);
                    }
                    builder.engine(name, buildRedisEngine(sharedPool, props, config, registry, cfg, meterRegistry, ctx));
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

    private TaskEngine buildRedisEngine(Pool<?> pool, TaskEngineProperties props,
                                        EngineConfig config, HandlerRegistry registry,
                                        TaskEngineProperties.Engine cfg,
                                        ObjectProvider<MeterRegistry> meterRegistry,
                                        ApplicationContext ctx) {
        TaskEngineProperties.Redis redisProps = props.getRedis();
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
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps(cfg, props, ctx));
        return TaskEngines.of(backend, config, registry, codec, hooks(ctx, meterRegistry, config));
    }

    private WorkerBackendOps workerOps(TaskEngineProperties.Engine cfg, TaskEngineProperties props,
                                       ApplicationContext ctx) {
        return switch (cfg.getWorker() == null ? "local" : cfg.getWorker()) {
            case "local" -> new LocalWorkerBackendOps();
            case "none" -> new NoOpWorkerBackendOps();
            case "k8s" -> k8sWorkerOps(props, ctx);
            default -> throw new IllegalStateException("unknown worker backend: " + cfg.getWorker());
        };
    }

    /**
     * K8s worker backend from starter properties. The worker-k8s module is an
     * optional dependency, so this method is only invoked after {@link #k8sWorkerOps}
     * decided to; class references resolve lazily on first execution.
     */
    private WorkerBackendOps k8sWorkerOps(TaskEngineProperties props, ApplicationContext ctx) {
        Class<?> clientType;
        try {
            clientType = Class.forName("io.fabric8.kubernetes.client.KubernetesClient");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "worker: k8s requires task-engine-worker-k8s on the runtime classpath", e);
        }
        var clients = ctx.getBeansOfType(clientType);
        if (clients.isEmpty()) {
            throw new IllegalStateException(
                    "worker: k8s requires a KubernetesClient bean (define one in your configuration)");
        }
        KubernetesClient client = (KubernetesClient) clients.values().iterator().next();
        var k8s = props.getK8s();
        if (k8s.getImage() == null || k8s.getImage().isBlank()) {
            throw new IllegalStateException("taskengine.k8s.image is required when an engine sets worker: k8s");
        }
        var builder = K8sWorkerConfig.builder(k8s.getNamespace(), k8s.getImage())
                .command(k8s.getCommand())
                .env(k8s.getEnv())
                .jobTtlSecondsAfterFinished(k8s.getTtlSecondsAfterFinished())
                .terminationGracePeriodSeconds(k8s.getTerminationGracePeriodSeconds())
                .permanentBackoffLimit(k8s.getPermanentBackoffLimit());
        if (k8s.getTemplateConfigMap() != null && !k8s.getTemplateConfigMap().isBlank()) {
            builder.templateFromConfigMap(client, k8s.getNamespace(),
                    k8s.getTemplateConfigMap(), k8s.getTemplateKey());
        } else if (k8s.getTemplateYaml() != null && !k8s.getTemplateYaml().isBlank()) {
            builder.templateYaml(k8s.getTemplateYaml());
        }
        return new K8sWorkerBackendOps(client, builder.build());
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

    /** Engine-level hooks: built-in metrics first, then any user/OTel {@link TaskLifecycle} beans. */
    private List<TaskLifecycle> hooks(ApplicationContext ctx, ObjectProvider<MeterRegistry> meterRegistry,
                                     EngineConfig config) {
        List<TaskLifecycle> hooks = new java.util.ArrayList<>(metricsHooks(meterRegistry, config));
        hooks.addAll(ctx.getBeansOfType(TaskLifecycle.class).values());
        return hooks;
    }

    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnClass(OpenTelemetry.class)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnBean(OpenTelemetry.class)
    public OpenTelemetryLifecycle openTelemetryLifecycle(OpenTelemetry openTelemetry) {
        return new OpenTelemetryLifecycle(openTelemetry);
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
