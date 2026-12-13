# 02 - Local implementation (task-engine-local)

Goal: implement the same **fork/join semantics** as the distributed version inside a single JVM, serving as the default backend, the unit-test backend, and a testbed for distributed behavior. It pursues low overhead, but does not "cut corners" semantically.

## 1. Composition

`task-engine-local` provides only one backend implementation: `LocalTaskBackendOps`.

```
LocalTaskBackendOps                 ← sole backend SPI implementation
  ├── ready / in-flight / delayed / DLQ
  ├── fork state + version + results
  ├── signal listeners
  └── fault injection

StandardEngineBackend.of(ops)   ← provided by core
  ├── StandardTaskBroker
  ├── StandardForkLedger
  ├── StandardDelayScheduler
  └── StandardSignalBus
```

The worker-level backend of the local engine uses core's built-in `LocalWorkerBackendOps` (spawning virtual threads, see `01` §4.7) — the local tier needs no separate worker module.

There is no `LocalTaskBroker` / `LocalForkLedger`. The four semantic interfaces are implemented by core's standard adapters; local is responsible only for the in-memory version of `claim/ack/snapshot/apply/schedule/watch`.

## 2. LocalTaskBackendOps data structures

```java
final class LocalTaskBackendOps implements TaskBackendOps {
    final BlockingDeque<Envelope> ready = new LinkedBlockingDeque<>(capacity);
    final DelayQueue<DelayedEnvelope> delayed = new DelayQueue<>();
    final ConcurrentHashMap<TaskId, InFlight> inFlight = new ConcurrentHashMap<>();
    final ConcurrentHashMap<ForkId, ForkRecord> forks = new ConcurrentHashMap<>();
    final ConcurrentLinkedQueue<DeadLetter> deadLetters = new ConcurrentLinkedQueue<>();
    final ScheduledExecutorService reaper;
}
```

`InFlight`:

```java
record InFlight(TaskId taskId, Envelope envelope, int deliveryCount,
                long leaseDeadlineNanos, String consumer) {}
```

`ForkRecord`:

```java
final class ForkRecord {
    final ForkId id;
    final ReentrantLock lock = new ReentrantLock();
    long version;
    ForkState state = OPEN;
    long submitted, pending, succeeded, failed, cancelled, links;
    long nextSequence;
    final Map<TaskId, TaskRecord> tasks = new HashMap<>();
    final List<EncodedResult> results = new ArrayList<>();
    final Set<ForkId> children = new HashSet<>();
    ForkId parent;
    Instant createdAt, settledAt, expiresAt;
    final List<Runnable> settledListeners = new ArrayList<>();
}
```

## 3. TaskBackendOps implementation

### 3.1 claim / renew / ack / nack

- `priority` tiering: ready is stored in separate lanes by LOW/NORMAL/HIGH; `claim` takes from the highest-priority non-empty lane in turn, then applies the critical-section requirement of the next item. For `claim`: `ready.pollFirst(timeout)` and "register in-flight + lease deadline" must be completed in the same critical section, avoiding an invisible state between the reaper and claim.
- `renew`: refreshes the lease.
- `ack`: removes the in-flight entry.
- `nack(RETRY, delay)`: removes the in-flight entry and puts it into the delay queue; `DEAD_LETTER`: removes it and writes a dead letter.
- **reaper** (every `visibilityTimeout / 4`): expired-lease in-flight entries are re-queued, with `deliveryCount + 1`; exceeding the maximum delivery count results in a dead letter.
- The local normal path does not redeliver; redelivery occurs only on explicit fault injection, `stop(ABORT)`, or a simulated crash in tests, used to verify at-least-once behavior consistent with the distributed version.

### 3.2 snapshot / apply / results

```java
ForkSnapshot snapshot(ForkId fork, SnapshotProjection p) {
    ForkRecord r = forks.get(fork);
    r.lock.lock();
    try {
        // Copy tasks filtered by projection: null=all, empty=read none, non-empty=copy only matching records
        return new ForkSnapshot(r.version, r.state, counts, filteredTasksCopy(r, p), ...);
    } finally {
        r.lock.unlock();
    }
}

ApplyResult apply(TransitionPlan plan) throws ConflictException {
    ForkRecord r = forks.get(plan.fork());
    r.lock.lock();
    try {
        if (plan.guard() == VersionGuard.REQUIRED && r.version != plan.expectedVersion())
            throw new ConflictException();   // SKIP: lock already serializes, no version comparison needed, still increments
        for (Mutation m : plan.mutations()) applyMutation(r, m);
        r.version++;
        return new ApplyResult(r.version, plan.sequence());
    } finally {
        r.lock.unlock();
        notifySettledOutsideLock(r);
    }
}
```

- `apply` is the sole write entry point; `StandardForkLedger` is responsible for computing the plan, and local only performs atomic application.
- `CreateFork` creates an empty `ForkRecord` inside the lock; `snapshot` of an unknown fork returns `version=0`.
- `Enqueue` writes to the local ready queue inside the lock; `pending++` and enqueueing are inseparable.
- `SetTask` updates task state/attempt/visibleAt; `AppendResult` appends a result; `UpdateFork` updates counts and state; `WriteDeadLetter` writes a dead letter; `LinkChild`/`CancelSubtree` update fork relationships.
- Settle notification runs outside the lock, avoiding deadlock from a listener acquiring the lock in reverse.
- `results` returns results after the specified sequence; after retention expires it returns `EXPIRED`.

### 3.3 schedule / watch / publish

- `schedule`: puts into `DelayQueue`; after expiry it re-enters ready; on close it cancels and counts.
- `watch`: synchronous callback; exceptions are isolated, a single listener failure does not affect other listeners.
- `publish`: triggers local listeners; used only for wake-up/cancellation broadcast, state is governed by the ledger.

## 4. Thread model

- **worker**: virtual thread slots managed by WorkerSupervisor according to `spawnMode`/`maxSlots`; each slot synchronously does claim → execute → ack. The kind of slot depends on the creation request: `PERMANENT` stays resident until `stop()`; `ONESHOT` exits the slot after handling one delivery (or an idle timeout). The local demand signal is triggered directly by `submit` (no polling). There is no two-level thread structure.
- **reaper**: a single daemon thread.
- **scheduler**: a single daemon thread.
- **TTL cleaner**: a single daemon thread.
- The task execution thread is the worker thread, interrupted directly on cancellation via `interrupt`.
- Blocking a handler on a virtual thread is cheap; the concurrency ceiling is controlled by `maxSlots` (`-1` means unlimited).

## 5. Execution flow

### 5.1 submit

```
fork.submit(type, input)
  -> StandardForkLedger.onSubmit
       snapshot -> LedgerPolicy.planSubmit
       plan = [CreateFork(first time), UpdateFork(pending+1, submitted+1), Enqueue(envelope)]
       ops.apply(plan)          // completed in one go inside the local lock
  -> lifecycle.onSubmitted(ref)
```

### 5.2 worker

```
claim -> StandardForkLedger.onStart
  PROCEED  -> handler.handle -> onSucceed -> lifecycle -> complete(Completion)
  SKIP_*   -> ack(delivery)
```

### 5.3 Retry

```
handler throws a retryable exception
  -> StandardForkLedger.onRetry
       plan = [SetTask(READY, attempt+1, visibleAt), ...]
       ops.apply(plan)
  -> lifecycle.onRetry
  -> ack(original delivery)
```

### 5.4 Cancellation

```
fork.cancel()
  -> StandardForkLedger.cancel
       plan = [UpdateFork(CANCELLED), CancelSubtree]
       ops.apply(plan)
  -> StandardSignalBus.publish(cancel)
  -> worker checks token / interrupts the in-flight thread
  -> messages not yet started are claimed, onStart returns SKIP_CANCELLED -> ack
```

## 6. Semantics and limitations

**Consistent with the distributed version**

- fork/task state machine, join idempotency, result ordering, attempt fencing, retry/dead-letter, cancellation semantics, pause/drain/stop behavior, startup fingerprint verification.

**Local-specific**

- No cross-process persistence: after the JVM exits, all queues, forks, and results are lost.
- No network partitions, no Redis failures; these are covered by the distributed adapters.
- Object references can be passed directly, without serialization.
- The queue can block producers (when bounded).

**Limitations**

- The concurrency ceiling of a single JVM is limited by heap and thread count; unsuitable for scaling across nodes.
- Results are kept in memory; retention / maxTasks / maxResultBytes must be set to prevent leaks.
- Fault injection is enabled only in test configuration (`LocalFaults.dropAck()`, `crashAfterExecute()`, etc.); production default is off.

## 7. Configuration

> **Implementation status**: `LocalBackendConfig` (bounded capacity / enqueue policy) is not yet wired as a config object; ready lanes are currently unbounded. The bounded-queue deadlock analysis in §8 applies once it lands.


```java
public record LocalBackendConfig(
        int queueCapacity,            // <= 0 means unbounded
        EnqueuePolicy enqueuePolicy,  // BLOCK | FAIL | DROP
        Duration reaperInterval,
        boolean faultInjectionEnabled
) {}
```

## 8. Why worth implementing separately

- Lets `core` development not depend on Redis;
- Lets users obtain complete fork/join/retry/cancellation/structured subtask capability within a single process;
- Gives every semantic point of the distributed adapters a repeatable, millisecond-level comparison test;
- Serves as the "reference TaskBackendOps implementation"; any new backend (Kafka, SQS, JDBC) can first align with local semantics.

## 9. Points to verify during implementation

- A bounded queue + blocking producer will not deadlock with join (join does not occupy a worker slot).
- During `pause`, in-flight work continues to completion and no new claiming occurs.
- `drain` can see delayed retries and open forks and will not falsely appear idle.
- After `stop(ABORT)`, in-flight messages can be redelivered (simulating the next startup).
- Fork TTL cleanup does not delete completed results that can still be joined (retention semantics).
- Version-conflict path of `apply`: on concurrent submit/complete only one succeeds, the other recomputes the plan.
