package io.github.invince.taskengine.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.github.invince.taskengine.EngineManager;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Starter assembly of the optional K8s worker backend: it must build when a
 * KubernetesClient bean and an image are present, and fail fast with an
 * actionable message when either is missing.
 */
class TaskEngineK8sWorkerAssemblyTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TaskEngineAutoConfiguration.class))
            .withBean("demoType", io.github.invince.taskengine.api.TaskType.class,
                    () -> io.github.invince.taskengine.api.TaskType.of(
                            "demo.echo", String.class, String.class, (in, ctx) -> in));

    private static final String[] ENGINE_PROPS = {
            "taskengine.engines.orders.queue=orders",
            "taskengine.engines.orders.backend=local",
            "taskengine.engines.orders.worker=k8s",
            "taskengine.engines.orders.spawn-mode=LAZY",
            "taskengine.k8s.namespace=workers",
    };

    @Test
    void k8sWorkerAssemblesWithClientBeanAndImage() {
        runner.withBean(KubernetesClient.class, () -> mock(KubernetesClient.class))
                .withPropertyValues(ENGINE_PROPS)
                .withPropertyValues("taskengine.k8s.image=example/worker:latest")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(EngineManager.class);
                    assertThat(ctx.getBean(EngineManager.class).engine("orders")).isNotNull();
                });
    }

    @Test
    void k8sWorkerWithoutClientBeanFailsFast() {
        runner.withPropertyValues(ENGINE_PROPS)
                .withPropertyValues("taskengine.k8s.image=example/worker:latest")
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasStackTraceContaining("worker: k8s requires a KubernetesClient bean");
                });
    }

    @Test
    void k8sWorkerWithoutImageFailsFast() {
        runner.withBean(KubernetesClient.class, () -> mock(KubernetesClient.class))
                .withPropertyValues(ENGINE_PROPS)
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasStackTraceContaining("taskengine.k8s.image is required");
                });
    }

    @Test
    void workerNoneAssemblesProducerStyleEngine() {
        runner.withPropertyValues(
                        "taskengine.engines.producer.queue=pq",
                        "taskengine.engines.producer.backend=local",
                        "taskengine.engines.producer.worker=none",
                        "taskengine.engines.producer.spawn-mode=LAZY")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx.getBean(EngineManager.class).engine("producer")).isNotNull();
                });
    }
}
