package io.github.invince.taskengine.model;

@FunctionalInterface
public interface Subscription extends AutoCloseable {
    Subscription NOOP = () -> {};

    @Override
    void close();
}
