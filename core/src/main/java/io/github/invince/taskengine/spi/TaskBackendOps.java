package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.model.SnapshotProjection;
import io.github.invince.taskengine.model.Subscription;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * The single task-level backend SPI. All fork/task state transitions go through
 * snapshot + apply (one atomic TransitionPlan); delivery goes through
 * claim/renew/ack/nack. Backends never see business decisions.
 */
public interface TaskBackendOps extends AutoCloseable {

    // delivery
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);
    void ack(Delivery delivery);
    void nack(Delivery delivery, NackAction action);
    BrokerStatus status();

    // state
    ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection);
    default ForkSnapshot snapshot(ForkId fork) {
        return snapshot(fork, SnapshotProjection.full());
    }
    ApplyResult apply(TransitionPlan plan) throws ConflictException;
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);

    // fingerprint meta (default: no persistent meta -> fingerprint validation skipped)
    default Optional<String> queueFingerprint() { return Optional.empty(); }
    default boolean storeQueueFingerprint(String fingerprint, boolean overwriteIfNewerSchema) { return false; }

    // delayed + wakeup (optional capabilities)
    void schedule(Envelope envelope, Instant dueAt);
    default Subscription watch(String channel, Consumer<String> listener) { return Subscription.NOOP; }
    default void publish(String channel, String event) {}

    TaskBackendCapabilities capabilities();

    @Override
    void close();
}
