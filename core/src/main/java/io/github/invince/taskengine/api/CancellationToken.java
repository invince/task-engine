package io.github.invince.taskengine.api;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Cooperative cancellation view for one execution attempt. */
public final class CancellationToken {
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicReference<Thread> owner = new AtomicReference<>();

    public boolean isCancelled() { return cancelled.get(); }

    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            Thread t = owner.get();
            if (t != null) t.interrupt();
        }
    }

    /** Called by the worker loop before running the handler. */
    public void bindOwner(Thread thread) { owner.set(thread); }

    public void clearOwner() { owner.compareAndSet(Thread.currentThread(), null); }
}
