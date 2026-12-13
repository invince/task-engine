package io.github.invince.taskengine.api;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.model.OutboxEntry;

/**
 * Observability hook invoked by an engine's outbox relay after a notification
 * task has been submitted to its delivery target. Used by the chain facade to
 * record which fork each continuation landed on (join/cancel bookkeeping).
 * Listener failures are logged and never affect delivery.
 */
public interface OutboxDeliveryListener {
    void onDelivered(OutboxEntry entry, TaskEngine target, TaskRef submitted);
}
