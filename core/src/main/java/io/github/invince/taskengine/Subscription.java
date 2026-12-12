package io.github.invince.taskengine;

@FunctionalInterface
public interface Subscription extends AutoCloseable {
    Subscription NOOP = () -> {};

    @Override
    void close();
}
