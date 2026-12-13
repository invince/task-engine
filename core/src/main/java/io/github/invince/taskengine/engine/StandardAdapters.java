package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.spi.Completion;
import io.github.invince.taskengine.spi.DelayScheduler;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.spi.EngineBackend;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.NoOpMonitorBackendOps;
import io.github.invince.taskengine.spi.NoOpWorkerBackendOps;
import io.github.invince.taskengine.spi.SignalBus;
import io.github.invince.taskengine.model.Subscription;
import io.github.invince.taskengine.spi.TaskBackendCapabilities;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.spi.TaskBroker;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import java.time.Instant;
import java.util.function.Consumer;

/** Standard semantic adapters: the only broker/ledger/scheduler/signal implementations. */
final class StandardAdapters {

    private StandardAdapters() {}

    static final class Broker implements TaskBroker {
        private final TaskBackendOps ops;
        Broker(TaskBackendOps ops) { this.ops = ops; }
        @Override public Delivery claim(ClaimRequest request) throws InterruptedException { return ops.claim(request); }
        @Override public void renew(Delivery delivery) { ops.renew(delivery); }
        @Override public void discard(Delivery delivery) { ops.ack(delivery); }
        @Override public void complete(Completion completion) { ops.ack(completion.delivery()); }
        @Override public void nack(Delivery delivery, NackAction action) { ops.nack(delivery, action); }
        @Override public BrokerStatus status() { return ops.status(); }
        @Override public void close() {}
    }

    static final class Scheduler implements DelayScheduler {
        private final TaskBackendOps ops;
        Scheduler(TaskBackendOps ops) { this.ops = ops; }
        @Override public void schedule(Envelope envelope, Instant dueAt) { ops.schedule(envelope, dueAt); }
        @Override public long pending() { return ops.status().delayed(); }
        @Override public void close() {}
    }

    static final class Signals implements SignalBus {
        private final TaskBackendOps ops;
        Signals(TaskBackendOps ops) { this.ops = ops; }
        @Override public Subscription subscribe(String channel, Consumer<String> listener) { return ops.watch(channel, listener); }
        @Override public void publish(String channel, String event) { ops.publish(channel, event); }
        @Override public void close() {}
    }

    static final class Backend implements EngineBackend {
        private final TaskBackendOps taskOps;
        private final WorkerBackendOps workerOps;
        private final MonitorBackendOps monitorOps;
        private final TaskBroker broker;
        private final StandardForkLedger ledger;
        private final DelayScheduler scheduler;
        private final SignalBus signals;

        Backend(TaskBackendOps taskOps, WorkerBackendOps workerOps) {
            this(taskOps, workerOps, new NoOpMonitorBackendOps());
        }

        Backend(TaskBackendOps taskOps, WorkerBackendOps workerOps, MonitorBackendOps monitorOps) {
            this.taskOps = taskOps;
            this.workerOps = workerOps;
            this.monitorOps = monitorOps == null ? new NoOpMonitorBackendOps() : monitorOps;
            this.broker = new Broker(taskOps);
            this.scheduler = new Scheduler(taskOps);
            this.signals = new Signals(taskOps);
            this.ledger = new StandardForkLedger(taskOps, signals);
        }

        @Override public TaskBackendOps taskOps() { return taskOps; }
        @Override public WorkerBackendOps workerOps() { return workerOps; }
        @Override public MonitorBackendOps monitorOps() { return monitorOps; }
        @Override public TaskBroker broker() { return broker; }
        @Override public StandardForkLedger ledger() { return ledger; }
        @Override public DelayScheduler scheduler() { return scheduler; }
        @Override public SignalBus signals() { return signals; }
        @Override public TaskBackendCapabilities capabilities() { return taskOps.capabilities(); }

        @Override public void close() {
            RuntimeException failure = null;
            try { workerOps.close(); } catch (RuntimeException e) { failure = e; }
            try { taskOps.close(); } catch (RuntimeException e) { if (failure == null) failure = e; }
            try { monitorOps.close(); } catch (RuntimeException e) { if (failure == null) failure = e; }
            if (failure != null) throw failure;
        }
    }

    static StandardEngineBackendFactory factory() { return new StandardEngineBackendFactory(); }
}
