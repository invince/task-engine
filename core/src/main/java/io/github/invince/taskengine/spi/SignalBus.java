package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.Subscription;

import java.util.function.Consumer;

/** Internal wakeup channel: notifications only, state always comes from the ledger. */
public interface SignalBus extends AutoCloseable {
    Subscription subscribe(String channel, Consumer<String> listener);
    void publish(String channel, String event);

    @Override
    void close();
}
