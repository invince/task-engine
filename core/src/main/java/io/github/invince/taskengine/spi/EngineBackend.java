package io.github.invince.taskengine.spi;

/** Assembled backend for one engine: storage plus the four standard semantic adapters. */
public interface EngineBackend extends AutoCloseable {
    TaskBackendOps taskOps();
    WorkerBackendOps workerOps();
    /**
     * Third aggregated backend component (monitoring store). Default NoOp so
     * existing custom EngineBackend implementations keep compiling; the
     * standard factory accepts a real one via its 3-arg overload. Code that
     * needs aggregates calls this separately from taskOps()/workerOps().
     */
    default MonitorBackendOps monitorOps() { return new NoOpMonitorBackendOps(); }
    TaskBroker broker();
    ForkLedger ledger();
    DelayScheduler scheduler();
    SignalBus signals();
    TaskBackendCapabilities capabilities();

    @Override
    void close();
}
