package io.github.invince.taskengine;

import java.time.Instant;

public interface DelayScheduler extends AutoCloseable {
    void schedule(Envelope envelope, Instant dueAt);
    long pending();

    @Override
    void close();
}
