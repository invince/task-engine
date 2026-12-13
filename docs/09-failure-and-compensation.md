# 09 - Failure, rollback, and compensation

> The old style hung callbacks such as `onError` / `onRollbackBeforeRetry` on the payload object itself.
> v2 removed callbacks **on the payload object**, but kept and unified `TaskLifecycle` registered on the code side
> (see `10-lifecycle.md`). The reason is not that rollback is unimportant, but that **callbacks cannot serve as a guarantee of distributed correctness**:
> a task may execute on any node, on any attempt, and the process may crash outright. Correctness must be built on
> persistent state and idempotent operations, not on "I will definitely be invoked on failure".

## 1. Division of labor between lifecycle hooks and rollback

Lifecycle hooks (`onFailure`, `afterExecute`, etc.) are suitable for monitoring, logging, resource cleanup, and
**non-critical** notification. They do not guarantee execution on crash, and they should not bear critical business rollback.

| Purpose | Where to put it |
|---|---|
| Monitoring start/end, logging, trace | `TaskLifecycle` (`10`) |
| Local resource cleanup | handler `finally` + `TaskLifecycle.afterExecute` |
| Cleanup before retry | cleanup-on-start / attempt scope (this document §4) |
| Critical failure compensation | compensation task (this document §5), driven by DLQ/terminal state |
| Critical "completion notification" | outbox / compensation task, do not rely only on hooks |

Mapping from in-object callbacks to unified hooks:

| In-object callback | TaskLifecycle |
|---|---|
| `onEnqueue` | `TaskLifecycle.onSubmitted` (producer side, best-effort) |
| `onStart` | `TaskLifecycle.beforeExecute` |
| `onFinish` | `TaskLifecycle.onSuccess` / `afterExecute` |
| `onError` | `TaskLifecycle.onFailure` + **compensation task** (critical rollback) |
| `onRollbackBeforeRetry` | `TaskLifecycle.onRetry` + **cleanup-on-start** |
| `onCancelToDo/onCancelProcessing/onTaskCancelled` | `TaskLifecycle.onCancelled` + `finally` + optional compensation task |

Events (`EngineEvent`) are for observation only and are not the sole basis for rollback correctness: in-memory listeners lose events,
and process exit misses them too. Critical compensation must land on a **persistent task**.

## 2. First distinguish four kinds of "rollback"

| Type | Example | Correct approach |
|---|---|---|
| Attempt-local cleanup | temp files, half-written buffers, local locks | handler `try/finally`, or cleanup-on-start |
| Single-task final-failure compensation | failed debit must release credit | persistent **compensation task**, idempotent, retryable |
| Cross-step / cross-service saga | order cancellation must return inventory + refund | explicit compensation task chain/orchestration, record business state |
| Database transaction | multi-table writes within one data source | local transaction; runtime is not responsible |

What the runtime can guarantee is "the task is ultimately recorded as succeeded/failed/dead-lettered"; it **does not guarantee rollback of business side effects**.

## 3. Attempt-local cleanup

Suitable for scenarios where resources are all within the current process and can be released on the exception path:

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            Path tmp = tempDir.resolve(
                    ctx.taskId() + "-" + ctx.attempt());
            try {
                writeRequest(tmp, order);
                return gateway.charge(read(tmp));
            } catch (Exception e) {
                Files.deleteIfExists(tmp);
                throw e;
            }
        });
```

Notes:

- `finally` does not run on `kill -9`, OOM, or power loss;
- therefore use **attempt-scoped naming + TTL cleanup** for temporary resources, do not rely on "deletion guaranteed on failure";
- the cleanup operation itself must be idempotent (`deleteIfExists`, `DELETE ... IF EXISTS`).

## 4. Cleanup before retry: cleanup-on-start

The retry-preceding callback of the old style assumed "clean up right after failure on the same object", whereas a retry may happen on
another node, so move the cleanup to **the start of the next attempt**:

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            // Idempotent: clean up the half-finished work left by this task's previous attempt
            staging.cleanup(order.id(), ctx.taskId());

            Staged staged = staging.write(order.id(), order);
            return gateway.charge(staged);
        });
```

Rules:

- Cleanup must be idempotent, and must handle the case where "the previous attempt left nothing at all";
- Do not rely on continuity of `ctx.attempt()` (reclaim / redelivery may skip or repeat);
- A better approach is to write each attempt to an independent key/file, atomically switch on success, and let old attempts be reclaimed by TTL.

## 5. Final-failure compensation

### 5.1 Approach available in current v2.0: compensation is a task

Write "rollback" as an ordinary `TaskType`, triggered by final failure:

```java
record ChargeFailure(String orderId, String taskId, int attempts,
                     String errorCode, String errorMessage) {}

TaskType<ChargeFailure, Void> COMPENSATE_CHARGE = TaskType.of(
        "charge.compensate", ChargeFailure.class, Void.class,
        (f, ctx) -> {
            // Idempotent: check business state first, return directly if already rolled back
            if (ledger.isReleased(f.orderId())) {
                return null;
            }
            credit.release(f.orderId());
            return null;
        });
```

Trigger sources, from least to most reliable:

| Trigger | Reliability | Applicable to |
|---|---|---|
| submit after `catch` inside handler | lost if the process crashes | non-critical, best-effort |
| `EngineEvent` listening | in-memory events may be lost/duplicated | observation, alerting, non-critical |
| DLQ / terminal-state scan | persistent, at-least-once | **critical compensation** (recommended) |
| outbox atomic with `onFail` | not lost, at-least-once | follow-up enhancement (see §5.2) |

The style triggered inside the handler (recommended only for loss-tolerable scenarios, and covering only fatal, not retry exhaustion):

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            try {
                return gateway.charge(order);
            } catch (FatalTaskException e) {
                Fork<Void> comp = ctx.forkDetached(
                        ForkOptions.defaults("charge.compensate"));
                comp.submit(COMPENSATE_CHARGE, failureOf(order, ctx, e));
                comp.seal();
                throw e;
            }
        });
```

The handler itself does not know (and should not know) about retry exhaustion; it must be driven by DLQ/terminal state.

A better production practice is to consume the DLQ or `TASK_DEAD_LETTERED` events and dispatch compensation tasks; the compensation task itself
carries a `RetryPolicy`, its failures go to the DLQ, and a manual fallback is needed.

### 5.2 Proposed enhancement: `withCompensation`

Declare compensation on `TaskType`, and have the runtime **atomically** enqueue the compensation task on final failure:

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class, handler)
    .withRetry(RetryPolicy.exponential(3, Duration.ofSeconds(1), 2.0, Duration.ofMinutes(1)))
    .withCompensation(COMPENSATE_CHARGE);   // TaskType<FailureRecord, Void>
```

Semantics:

1. `onFail` in the same atomic unit: writes FAILED, pending--, enqueues the compensation envelope;
2. The compensation task and the original task share the same queue (or the configured compensation queue), so under Redis they can be atomic in the same slot;
3. The compensation task is an ordinary task: it has its own retry, dead letter, and observability;
4. The idempotency key of the compensation task is recommended to be the `original taskId`;
5. The compensation task itself fails → DLQ, requiring manual handling/alerting; it will not recurse infinitely.

This enhancement solves the "trigger source may be lost" problem of §5.1, but it requires new APIs and ledger fields,
so it is listed as a pending decision (see `08` §5 and this document §10).

### 5.3 Idempotency of compensation

A compensation task is at-least-once just like an ordinary task:

- Use the **original taskId + business key** as the unique constraint/idempotency key;
- Check business state before executing (`already released?`);
- Do not depend inside compensation on "which compensation attempt this is";
- Record business state on compensation success too, for duplicate-call judgement.

## 6. Rollback on cancellation

Cancellation is cooperative and best-effort:

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            try {
                return gateway.charge(order, ctx.cancellation());
            } catch (TaskCancelledException e) {
                gateway.voidIfCharged(order);   // idempotent check
                throw e;
            } finally {
                staging.cleanup(ctx.taskId());
            }
        });
```

Notes:

- `fork.cancel()` is a terminal state, but it does not wait for in-flight side effects to finish;
- results that succeeded before cancellation are retained; late success results after cancellation are ignored (see `01` §3.8);
- if cancellation also needs business compensation, dispatch a compensation task just as for final failure; do not assume in-flight work has stopped.

## 7. Fork / batch-level failure

- `JoinResult.failures()` shows which subtasks failed; `requireAllSucceeded()` decides whether to throw;
- after catching in the parent task, the whole batch can be compensated (e.g. whole-order rollback); the compensation task uses a **deterministic taskId**
  to guarantee the parent task re-run will not dispatch twice;
- `LinkOptions.failParentOnChildFailure` can make a child failure directly cause parent failure;
- The parent task itself is also at-least-once; on re-run, check business state first to avoid duplicate compensation.

## 8. Things not to do

- Do not perform irreversible critical business actions in an `EngineEvent` listener (events may be lost/duplicated);
- Do not use `finally` to bear cross-process resource reclamation;
- Do not implement "rollback" as deleting messages or modifying queues (messages are not business state);
- Do not assume attempts increase continuously from 1;
- Do not throw a retryable exception inside a compensation task without setting a bound.

## 10. Pending decisions

> Consolidated tracking: see .

1. ~~Whether to add `TaskType.withCompensation(...)`~~ **Decided: add in the next version** (this version relies on §3/§4 local cleanup and cleanup-on-start to hold the line);
2. Programmatic DLQ consumption API (`engine.deadLetters()` / `DeadLetterSource`);
3. Whether compensation tasks go in the same queue or a separate compensation engine (a separate engine allows separate rate limiting/isolation);
4. Operational process after compensation failure (DLQ replay, manual confirmation, alert level);
5. Whether cross-service sagas need an orchestration layer in v2.0 (current recommendation: implement on the business side or in a later module).
