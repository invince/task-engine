package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.Envelope;

import java.time.Instant;

public interface DelayScheduler extends AutoCloseable {
    void schedule(Envelope envelope, Instant dueAt);
    long pending();

    @Override
    void close();
}
