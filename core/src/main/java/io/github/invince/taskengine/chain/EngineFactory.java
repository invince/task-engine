package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;

/**
 * Creates a stage engine from its config and its (already decorated)
 * registry. Supplied to {@code ChainedEngine.Builder.engineFactory} so the
 * builder stays backend-agnostic (core does not depend on any backend).
 */
@FunctionalInterface
public interface EngineFactory {
    TaskEngine create(EngineConfig config, HandlerRegistry registry);
}
