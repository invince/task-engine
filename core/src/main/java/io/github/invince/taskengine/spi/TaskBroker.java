package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.NackAction;

/** Pull-model delivery semantics (worker actively claims; never a listener callback). */
public interface TaskBroker extends AutoCloseable {
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);

    /** Discard a delivery the ledger judged non-executable (SKIP_*). */
    void discard(Delivery delivery);

    /** Confirm a durably recorded completion/retry/failure transition. */
    void complete(Completion completion);

    void nack(Delivery delivery, NackAction action);
    BrokerStatus status();

    @Override
    void close();
}
