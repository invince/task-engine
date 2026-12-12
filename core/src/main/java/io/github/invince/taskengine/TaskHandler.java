package io.github.invince.taskengine;

@FunctionalInterface
public interface TaskHandler<I, O> {
    O handle(I input, TaskContext ctx) throws Exception;
}
