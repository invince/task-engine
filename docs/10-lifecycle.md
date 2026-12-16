# 10 - Task lifecycle and extension points

> Conclusion first: **lifecycle hooks are retained, but they must be unified and registered on the code side, not placed on the payload.**
> They suit monitoring, logging, metrics, resource initialization, and non-critical notification; **critical side effects must still go through a persistent
> outbox or a compensation task**, and cannot rely solely on a hook that may not execute.
> Note the distinction between two "lifecycles": this chapter covers **per-task hooks**; engine start/stop (`start/pause/retire/stop/close`, see `01` §5.3) go through the `TaskEngine` API and do not pass through hooks. The self-destruction wrap-up of a oneshot worker (wait for quiescence → `close()` → process exit) belongs to the latter plus app-entry orchestration, not to any hook triggering it.

## 1. First correct one phrasing

It was previously said that "v2 removes lifecycle callbacks"; the accurate phrasing is:

- What is removed is **in-object callbacks inside the payload object, travelling with the data**;
- What is retained and added is **lifecycle extension points registered on `TaskType` / `TaskEngine`**.

The difference between the two:

| | In-object callback | TaskLifecycle |
|---|---|---|
| Code location | inside the payload object | handler code registered on the node |
| Across nodes | depends on the object executing locally | every worker node registers the same code |
| Whether executed | implicit, hard to unify | invoked by the runtime at fixed stages |
| Failure semantics | mixed into task execution | explicitly "observation/extension", by default does not affect the task's terminal state |
| Reliable side effects | easily misused | critical actions go through outbox / compensation task |

So "Task is data, Handler is code" still holds; lifecycle is code too, not data.

## 2. Lifecycle stages

```java
public interface TaskLifecycle {
    default void onSubmitted(TaskRef ref) {}

    default void beforeExecute(TaskContext ctx) {}

    default void onSuccess(TaskContext ctx, Object result) {}

    /** Terminal outbox collection point (success): enqueue must-deliver notifications here via ctx.outbox(). */
    default void onOutboxSuccess(TaskContext ctx, Object result) {}

    default void onRetry(TaskContext ctx, Throwable error, int nextAttempt) {}

    default void onFailure(TaskContext ctx, Throwable error) {}

    /** Terminal outbox collection point (failure): see onOutboxSuccess. */
    default void onOutboxFailure(TaskContext ctx, Throwable error) {}

    default void onCancelled(TaskContext ctx) {}

    default void afterExecute(TaskContext ctx, TaskOutcome outcome) {}
}
```

`TaskOutcome`:

```java
public record TaskOutcome(
        TaskId taskId,
        String typeId,
        int attempt,
        TaskState state,        // SUCCEEDED / FAILED / CANCELLED / DEAD_LETTERED / RETRY_SCHEDULED
        Throwable error,         // null when there is no error
        Instant startedAt,
        Instant finishedAt
) {}
```

Registration:

```java
// Single TaskType
TaskType<Order, Receipt> CHARGE = TaskType.of("charge", Order.class, Receipt.class, handler)
        .withLifecycle(new ChargeMetrics());

// Engine-wide common extension (monitoring, logging, auditing)
TaskEngine engine = TaskEngines.of(backend, config, registry, codec,
        List.of(new EngineMonitor()));
```

Composition order:

- `beforeExecute` / `onSuccess` / `onRetry` / `onFailure` / `onCancelled`:
  **engine-level executes first, type-level executes after**;
- `afterExecute`: **type-level executes first, engine-level executes after** (like stack unwinding);
- Each hook is isolated independently: if one throws, log it and continue to the next; the task's terminal state is unaffected.

## 3. Execution order (relative to ledger and ack)

### 3.1 Submission (producer node)

```
fork.submit
  -> ledger.onSubmit
       -> plan: pending++ , submitted++ , Enqueue
       -> backend.apply(plan)                  (atomic)
  -> lifecycle.onSubmitted(ref)                (best-effort)
```

`onSubmitted` is invoked after submission succeeds; if it throws, only log it, do not roll back the submission.
It runs on the producer node and does not guarantee visibility on worker nodes.

### 3.2 Execution (worker node)

```
claim
  -> ledger.onStart
       -> plan: SetTask(RUNNING, attempt, owner)
       -> backend.apply(plan)
       -> PROCEED / SKIP_*
  -> lifecycle.beforeExecute(ctx)              // PROCEED only
  -> handler.handle(input, ctx)

     Success:
       -> ledger.onSucceed(...) -> apply        (terminal state/result/counts/possible settle)
       -> lifecycle.onSuccess(ctx, result)      -> Completion
     Retryable:
       -> ledger.onRetry(...) -> apply          (SetTask visibleAt, pending unchanged)
       -> lifecycle.onRetry(ctx, error, nextAttempt) -> Completion
     Non-retryable / retries exhausted:
       -> ledger.onFail(...) -> apply           (terminal state + DLQ + counts + possible settle)
       -> lifecycle.onFailure(ctx, error)       -> Completion
     Cancellation:
       -> ledger.onCancel(...) -> apply         (terminal state/counts)
       -> lifecycle.onCancelled(ctx)            -> Completion

  finally:
       -> lifecycle.afterExecute(ctx, outcome)
       -> broker.complete(completion)                // or discard(delivery) on SKIP
```

Key rules:

1. **Hooks execute after the ledger terminal state is written and before ack**; hooks see the authoritative result.
2. `onSucceed/onRetry/onFail` return a `Completion`; `ack` is responsible only for consuming the delivery handle,
   no longer bearing state writes.
3. By default hooks **cannot change** the task's terminal state; throwing an exception is only logged, the handler is not re-run.
4. Why failing a hook cannot be used to re-run the task: the handler may already have produced side effects, re-running would execute repeatedly;
   what needs retrying is "the action inside the hook", not the whole task.
5. `beforeExecute` is the sole exception: it happens before the handler, and throwing an exception is treated as task failure
   (retryable/non-retryable decided by the exception type).
6. On process crash `afterExecute` does not execute; monitoring and auditing must fall back to the ledger/events,
   and must not assume a hook definitely runs to completion.

## 4. What hooks can and cannot do

| Purpose | Suitable | Explanation |
|---|---|---|
| Recording start/end times | Yes | the ledger itself already has times; hooks are for custom metrics |
| Logging, trace spans | Yes | note hooks execute on the same worker thread |
| Resource initialization / release | Yes | `beforeExecute` + `afterExecute`; not released on crash |
| Sending non-critical notifications | Yes | may be lost/duplicated |
| Critical business side effects (debit, sending messages, rollback) | **No** | use outbox or compensation task |
| Modifying the task result | No | the result is determined before `onSucceed` |
| Blocking and waiting for a task of the same engine | No | would occupy a worker slot, possibly deadlock |

## 5. Monitoring example

```java
final class EngineMonitor implements TaskLifecycle {
    private final MeterRegistry meters;

    @Override
    public void beforeExecute(TaskContext ctx) {
        meters.counter("worker.task.started", "type", ctx.typeId()).increment();
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        meters.timer("worker.task.duration",
                        "type", outcome.typeId(),
                        "outcome", outcome.state().name())
                .record(Duration.between(outcome.startedAt(), outcome.finishedAt()));
    }
}
```

- The timeline is governed by the ledger's `startedAt/finishedAt`; hooks merely forward the data to metrics.
- If a worker crashes, `afterExecute` does not execute: use a `TASK_DEAD_LETTERED`/reclaim event to add an
  "unknown ending" metric, rather than leaving monitoring permanently missing data.

## 6. "Sending a message to a queue at the end"

**One-sentence definition**: the outbox is a **pending-send list** written in the same transaction/plan as the terminal state — do not send messages directly; first store "the message to be sent" as a piece of data, and who eventually delivers it (a notification task in the same engine, or an independent relay scanning the table and delivering to MQ) is a later concern; this way "business state has changed" and "notification is ready to send" hold at the same instant.

Here there are three reliability levels, which must be chosen clearly:

### 6.1 Send directly in a hook (best-effort)

```java
@Override
public void onSuccess(TaskContext ctx, Object result) {
    mq.publish("order.completed", toEvent(ctx, result));
}
```

- Simple; but may be lost if the process crashes or MQ is briefly unavailable;
- May also be duplicated (the hook runs before ack, ack loss causes redelivery, but `onStart` seeing the terminal state skips the handler,
  and the hook will not run again either — so redelivery will not resend; real duplication comes from MQ's own retries).
- Suitable only for notifications where "losing it does not matter".

### 6.2 Same-engine queue: outbox (implemented)

```java
@Override
public void onSuccess(TaskContext ctx, Object result) {
    ctx.outbox().enqueue(NOTIFY, new OrderCompleted(ctx.taskId(), result));
}
```

- The runtime merges the outbox record into `onSucceed`'s `TransitionPlan` (local lock / Redis Lua / DB transaction);
- Dedicated collection points exist on `TaskLifecycle`: `onOutboxSuccess` / `onOutboxFailure` run right after `onSuccess` / `onFailure` and before the terminal apply — that is the discoverable place to enqueue; the handler may also call `ctx.outbox()` directly during execution.
- After successful submission, a relay delivers it, at-least-once; consumers are idempotent by `taskId`;
- Same queue/same slot can `XADD` directly in the terminal-state script, introducing no extra external MQ.
- Targeting: the source engine is **bound** at assembly time to its single outbox target (`engine.bindOutboxTarget(targetEngine)` — no per-type routing); relay delivery goes to that target, or to the source engine itself when unbound. (Chain continuation routing is internal and separate.) Missing type registration on the bound target fails fast at enqueue time, before the terminal commit — never silently after it.
- Default engines serve exactly one task type (enforced at construction, see `01`): the order engine and the notify engine above are separate engines on purpose, so their slots and priorities cannot starve each other.

```mermaid
sequenceDiagram
    autonumber
    participant H as "Handler / lifecycle hook"
    participant C as "Context collector"
    participant W as "Worker"
    participant L as "LedgerPolicy"
    participant B as "Backend apply"
    participant R as "Outbox relay thread"
    participant T as "Target engine"
    H->>C: ctx.outbox().enqueue(type, payload)
    Note over C: per-attempt memory only, discarded on retry or cancel
    W->>L: drainOutbox into onSucceed / onFail
    L->>L: plan = terminal SetTask + result + AppendOutbox entries
    L->>B: apply plan atomically
    Note over B: local fork lock, Redis same Lua script with RPUSH
    loop every outboxPollInterval, default 200ms
        R->>B: pollOutbox(16)
        B-->>R: persisted entries
        R->>T: resolve bound engine by typeId, fork submit, seal
        R->>B: markOutboxSent(entryId)
    end
    T->>T: workers claim and execute the notification task
```

What happens after an entry lands in the list:

1. **Drain at terminal**: `Worker` calls the terminal lifecycle hooks first, then drains the collector into `ledger.onSucceed/onFail`, which merges `AppendOutbox` mutations into the terminal `TransitionPlan`.
2. **Atomic persist**: the backend applies the whole plan or nothing — local backend appends to its in-memory outbox list under the fork lock; Redis `RPUSH`es the encoded entry onto the queue's outbox list inside the same Lua script as the terminal writes. A crash before apply loses both the terminal state and the entries (the delivery redelivers and re-executes); a crash after apply loses neither.
3. **Relay**: a scheduled thread inside every started engine polls `pollOutbox(16)` every `outboxPollInterval` (default 200 ms). For each entry it looks up the type in this engine's registry and submits it as a notification task in its own fork (entryId as that delivery's idempotency key, source linkage in tags), seals, and only then calls `markOutboxSent`.
4. **Crash window**: crashing between the notification submit and `markOutboxSent` redelivers the entry with the same entryId — at-least-once, consumers dedupe on entryId.
5. **Discards**: entries collected during an attempt that ends in retry or cancellation are dropped with the collector (the re-executed attempt re-enqueues); entries whose type is not registered on the relaying engine are logged and dropped to avoid a poison spin loop.
6. **Delivery contract (decided 2026-12-16)**: the relay is **at-least-once** and does not dedupe across deliveries — each delivery creates a fresh target fork, so the fork-local idempotency key cannot suppress a redelivery (submit-succeeded-but-`markOutboxSent`-failed) or a concurrent second relay polling the same snapshot. The downstream handler may therefore execute more than once for one entry and **must dedupe its side effects by the `outbox.entryId` tag** (or a business key); relay-level exactly-once is not promised. Covered by `ChainOutboxDualBackendIntegrationTest` (mark-failure redelivery, second-hop redelivery, concurrent dual relay).


### 6.3 External MQ: transactional outbox + relay

- The terminal state and the outbox row are written in the same database transaction;
- An independent relay polls unsent records and marks them after successful sending;
- This is the standard practice for cross-system "at-least-once"; v2.0 may provide it as an extension module, not put it in core.

> Key point: **do not use `afterExecute` to directly perform actions that "must be delivered"**. It is not bound to the terminal state,
> and it is lost within the crash window. The outbox is the correct abstraction.

## 7. Initialization and cleanup

```java
final class ResourceLifecycle implements TaskLifecycle {
    @Override
    public void beforeExecute(TaskContext ctx) {
        ctx.tags().put("conn", pool.borrow());
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        pool.release(ctx.tags().get("conn"));
    }
}
```

Notes:

- `afterExecute` does not guarantee execution on crash; pools/files/locks must fall back to TTL, leases, or startup cleanup;
- Initialization and cleanup must be idempotent;
- Do not do long blocking inside hooks; when asynchronous work is needed, deliver to an independent executor, but mind backpressure.

## 9. Design constraints

1. Hooks are **code** and must be registered on every node that may consume the queue; the registry fingerprint includes
   the typeId set, **not** the lifecycle implementation (allowing different monitoring adapters on different nodes).
2. Hooks must be thread-safe, stateless or read-only; the same instance may be concurrently invoked by multiple worker threads.
3. Hook exceptions are isolated; by default only logged, tasks are unaffected.
4. Do not call APIs that wait on the same engine inside hooks; when deriving tasks, use `ctx.forkDetached` /
   outbox, and specify explicitly whether to link.
5. Hook execution time counts into task duration; monitoring must be able to distinguish handler time from hook time.
6. Hooks do not participate in fencing: a stale attempt's hook will not be "revoked" because the attempt expired,
   so actions inside hooks must be idempotent.

## 10. Implementation location and module ownership

Lifecycle is **code**, registered by the node just like handlers, and is not transmitted with the payload. Placement falls into three categories:

### 10.1 SPI and call sites (core)

- `TaskLifecycle`, `TaskOutcome`, `LifecycleChain` live in `task-engine-core`,
  suggested package `io.github.invince.taskengine.lifecycle`;
- Call sites are in core's worker execution loop (`Worker` / `TaskExecutor`):
  ```
  claim -> ledger.onStart -> apply -> lifecycle.beforeExecute -> handler
        -> ledger terminal state -> apply -> lifecycle.onXxx -> afterExecute -> ack(completion)
  ```
- `LifecycleChain` is responsible for composing engine-level and type-level hooks, isolating exceptions, and guaranteeing order;
  **not placed in the broker or ledger** — the storage layer should not know about hooks.

### 10.2 Common implementations (starter / adapter modules)

| Implementation | Location |
|---|---|
| `MetricsLifecycle` (Micrometer) | `task-engine-spring-boot-starter` or standalone `task-engine-micrometer` |
| `LoggingLifecycle` | starter |
| `TracingLifecycle` (OpenTelemetry) | optional `task-engine-opentelemetry` |
| `AuditLifecycle` (writes audit tables/logs) | user application or standalone module |

These implementations contain no business rules and can be deployed differently per node (e.g. only some nodes connect monitoring).

### 10.3 Business implementations (user application)

- Hooks containing business semantics such as `ChargeMetrics`, `OrderAudit`, `SendNotification`
  live in **user application code**, packaged together with the handler;
- Must be registered on every worker node that may consume the queue (otherwise behavior is inconsistent);
- When reliable side effects are needed, use outbox/compensation tasks inside the hook, and do not directly depend on hook execution succeeding.

### 10.4 Assembly example

```java
// At application startup
TaskEngine engine = TaskEngines.of(backend, config, registry, codec,
        List.of(new MetricsLifecycle(meterRegistry),   // common
                new OrderAudit(auditRepository)));     // business

// Or attach to a single TaskType only
TaskType.of("charge", Order.class, Receipt.class, handler)
        .withLifecycle(new ChargeMetrics());
```

- Engine-level: all tasks of that engine pass through;
- Type-level: affects only that TaskType;
- The two can be stacked; order see §2;
- No JVM-global static registration; each engine is independent.

## 11. Pending questions

Consolidated into :

- Hook failure policy: **decided, no `FAIL_TASK`/`DEAD_LETTER` tier** — terminal-hook failures are only logged and ignored (the task terminal state is already persisted and cannot be re-judged), and `beforeExecute` exceptions follow task-failure semantics.
- Whether hooks support asynchronous execution; if asynchronous, how to guarantee ordering and backpressure?
- Whether `ctx.outbox()` enters v2.0; whether the relay for external MQ is a standalone module?
- Whether `onSubmitted` is retained (producer side, best-effort)?
- Does hook order (engine/type, before/after) need a finer-grained `Order` annotation?
