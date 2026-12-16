package io.github.invince.taskengine.admin;

import io.github.invince.taskengine.EngineManager;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.context.annotation.Bean;

/** Registers the read-only task-engine Actuator endpoint when an EngineManager bean exists;
 *  the mutating endpoint only when {@code taskengine.admin.mutations-enabled=true}. */
@AutoConfiguration
@ConditionalOnClass(Endpoint.class)
@ConditionalOnBean(EngineManager.class)
public class TaskEngineAdminAutoConfiguration {

    @Bean
    public TaskEngineAdminEndpoint taskEngineAdminEndpoint(EngineManager manager) {
        return new TaskEngineAdminEndpoint(manager);
    }

    @Bean
    @ConditionalOnProperty(prefix = "taskengine.admin", name = "mutations-enabled", havingValue = "true")
    public TaskEngineAdminMutationsEndpoint taskEngineAdminMutationsEndpoint(EngineManager manager) {
        return new TaskEngineAdminMutationsEndpoint(manager);
    }
}
