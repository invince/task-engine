package io.github.invince.taskengine.conformance;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.task.local.LocalTaskEngines;

class LocalConformanceTest extends AbstractEngineConformanceTest {
    @Override
    protected String backendName() {
        return "local";
    }

    @Override
    protected TaskEngine newEngine(String queue, HandlerRegistry registry, int concurrency) {
        return LocalTaskEngines.local(baseConfig(queue, concurrency), registry);
    }
}
