package io.github.invince.taskengine;

import java.time.Duration;

/** Engine facade: fork/submit/seal/join plus engine lifecycle. */
public interface TaskEngine extends AutoCloseable {
    <R> Fork<R> fork(ForkOptions options);

    /** Extension item (cross-process fork recovery); not implemented in this release. */
    default Fork<?> attach(ForkId forkId) {
        throw new UnsupportedOperationException("attach is an extension item, not implemented in this release");
    }

    <I, O> TaskRef dispatch(TaskType<I, O> type, I input);

    <I, O> O call(TaskType<I, O> type, I input, Duration timeout);

    String name();

    EngineConfig config();

    void start();

    void pause();

    void resume();

    boolean isPaused();

    /** Irreversible drain-to-exit: no new claims or spawns, in-flight finishes, slots exit. */
    void retire();

    DrainResult drain(Duration timeout);

    boolean awaitQuiescence(Duration timeout);

    void requestWorker(WorkerKind kind);

    EngineStatus status();

    void stop();

    @Override
    void close();
}
