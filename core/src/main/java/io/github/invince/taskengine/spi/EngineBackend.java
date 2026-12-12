package io.github.invince.taskengine.spi;

/** Assembled backend for one engine: storage plus the four standard semantic adapters. */
public interface EngineBackend extends AutoCloseable {
    TaskBackendOps taskOps();
    WorkerBackendOps workerOps();
    TaskBroker broker();
    ForkLedger ledger();
    DelayScheduler scheduler();
    SignalBus signals();
    TaskBackendCapabilities capabilities();

    @Override
    void close();
}
