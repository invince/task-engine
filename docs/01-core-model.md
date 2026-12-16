# 01 - Core model and runtime

This document defines `task-engine-core`: the backend-independent task model, fork/join semantics, state machine, SPI, and runtime.
Both the local and distributed adapters must satisfy the contract defined here.

## 1. Terminology

| Term | Meaning |
|---|---|
| **Engine** | A logical queue (queue) + handler registry + worker budget. One JVM can have multiple engines. The logical engine key is the `queue` name (e.g. `orders`); a process instance additionally has an instance key (pod name + startup UUIDv7) as the consumer/lease owner. |
| **TaskType&lt;I,O&gt;** | A registered task type: `typeId` + input/result types + handler + default retry policy. |
| **TaskHandler&lt;I,O&gt;** | Code on a node: `O handle(I input, TaskContext ctx)`. |
| **TaskEnvelope** | The message delivered through the broker: task id, fork id, typeId, payload, attempt, deadline, trace, etc. |
| **TaskId** | The logical task id, unchanged across retries (system-generated UUIDv7, time-ordered; e.g. `019f3a2d-91ab-7e77-…`). Business judgment keys instead use the deterministic `(forkId, idempotencyKey)`, and a random id is not used as a judgment key. |
| **ForkId** | The join scope id. Either a system-generated UUIDv7, or deterministically derived by the caller from a business batch id (e.g. `batch:order-import:20261211-42`); the latter supports re-running an entire batch while reusing the same fork. |
| **Fork&lt;R&gt;** | The batch scope + handle for one fork/join: submit, seal, join, cancel. It contains multiple task records (in the extension phase it also contains child fork link obligations). |
| **TaskRef** | `(taskId, forkId, sequence)`, the lightweight return value of submit. |
| **TaskHandle&lt;O&gt;** | `TaskRef` + a per-task `CompletableFuture<O>` (only in the `PER_TASK` result mode). |
| **Link** | A parent fork's waiting obligation toward a child fork: the parent fork's pending count includes it. |
| **Attempt** | The execution attempt sequence number, starting from 1; used as a fencing token. |
| **Delivery** | One physical delivery: `envelope + deliveryId + deliveryCount + consumerId`; `effectiveAttempt = max(envelope.attempt, deliveryCount)` for fencing. It is produced by claim and terminated by complete/discard, and renew extends its lease. |
| **Lease / Visibility** | A worker's lease on a message; after a timeout it can be claimed again by another worker. |
| **Ledger** | The authoritative state: fork counts, task terminal states, and results. It is not a cache. |

## 2. Task model

### 2.1 TaskType

```java
public final class TaskType<I, O> {
    public String id();
    public Class<I> inputType();
    public Class<O> resultType();
    public TaskHandler<I, O> handler();
    public RetryPolicy retryPolicy();
    public Duration defaultTimeout();
    public List<TaskLifecycle> lifecycle();
}
```

Creation:

```java
TaskType<LoadReq, Loaded> LOAD = TaskType
        .of("order.load", LoadReq.class, Loaded.class, (req, ctx) -> loader.load(req))
        .withRetry(RetryPolicy.exponential(
                3, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30)))
        .withTimeout(Duration.ofMinutes(2))
        .withLifecycle(new LoadMetrics());
```

Constraints:

- `typeId` is unique within one engine, and the whole string is the identity (the system matches the whole string exactly and does not parse it). A plain type name of the form `domain.action` (e.g. `order.enrich`) is recommended, **without a version suffix**: nobody parses or checks a suffix, and adding one is mere over-engineering. When an incompatible contract change is truly needed, use a new type name instead (e.g. `order.enrich2`); old and new types can coexist and be registered at the same time; compatible evolution is achieved by adding payload fields without breaking the format. It is not the version of a single task instance (instance identity is `taskId`, execution order is `attempt`).
- All nodes that may consume this queue must register the **same** set of TaskTypes. At engine startup, the registry fingerprint is compared with the queue metadata; on mismatch, fail-fast.
- During rolling upgrades, compatibility is preserved by introducing a new `typeId` version or by draining old nodes first.

### 2.2 TaskHandler

```java
@FunctionalInterface
public interface TaskHandler<I, O> {
    O handle(I input, TaskContext ctx) throws Exception;
}
```

Rules:

- **The return value is the result**. There is no need to complete a future manually.
- **Throwing an exception means failure**. Returning normally without throwing means success.
- A handler must be **idempotent**: at-least-once means the same `taskId` may execute multiple times.
  `ctx.taskId()` does not change across retries, and `ctx.attempt()` increments.
- A handler is a bean/object on the node and can have Spring dependencies injected; **the payload is data only**,
  it does not carry the handler, and `SpringContextHolder` is not needed.
- Cancellation is cooperative: check `ctx.cancellation().isCancelled()` and respond to thread interruption.
- Long-running tasks do not need to renew their lease themselves: the runtime renews it automatically; `ctx.heartbeat()` is reserved for special scenarios.
- **The payload does not carry lifecycle callbacks**: object-internal methods such as `onError`/`onRollbackBeforeRetry` no longer exist.
  Lifecycle is unified as `TaskLifecycle` registered on `TaskType`/`TaskEngine` (monitoring, logging, resource
  initialization, etc.); critical rollback is still borne by compensation tasks. See `10-lifecycle.md` and
  `09-failure-and-compensation.md`.

### 2.3 TaskContext

The **runtime view** during handler execution (an object that lives only within this attempt; built by the worker after `onStart` returns `PROCEED`, and discarded when execution ends). Its division of labor with the other two per-task objects: `Envelope`=the message in the broker (payload+identity), `TaskRecord`=the persistent state in the ledger, `TaskContext`=the copy given to code during execution (identity/attempt/time/cancellation/renewal/spawning child forks). Lifecycle hooks share this same copy.

```java
public interface TaskContext {
    TaskId taskId();
    ForkId forkId();
    String typeId();
    int attempt();

    Instant submittedAt();
    Instant startedAt();
    Optional<Instant> deadline();

    /** Remaining time until the deadline; returns fallback (not less than 0) when there is no deadline. */
    default Duration remaining(Duration fallback) {
        return deadline()
                .map(d -> {
                    Duration left = Duration.between(Instant.now(), d);
                    return left.isNegative() ? Duration.ZERO : left;
                })
                .orElse(fallback);
    }

    CancellationToken cancellation();
    void heartbeat();

    // forkChild is an extension item, not implemented in v2.0
    <R> Fork<R> forkDetached(ForkOptions options);  // not linked

    Map<String, String> tags();
}
```

> Lifecycle hooks (`TaskLifecycle`) read task information through `TaskContext`/`TaskOutcome`;
> for the specific phases and execution order, see `10-lifecycle.md`.

`forkChild` (structured linked spawning) is downgraded to an extension reservation: v2.0 keeps only `forkDetached`, and automatic continuation goes through the pipeline module (`docs/12`). The design archive is in 3.6 and .

### 2.4 Failure classification

| Exception | Handling |
|---|---|
| `RetryableTaskException(code, msg)` | Retry according to the policy (if attempts remain) |
| `FatalTaskException(code, msg)` | Do not retry; fail / dead-letter directly |
| `TaskCancelledException` | Cancelled; do not retry |
| `TaskTimeoutException` | Produced by the runtime; whether to retry is decided by the policy |
| Other `Exception` | By default judged according to `RetryPolicy.retryOn` (default: retryable) |
| `Error` | Do not retry; fail / dead-letter; the worker keeps running |
| Deserialization / unknown typeId | Do not retry; dead-letter immediately (poison message) |

Errors across processes cannot arbitrarily deserialize `Throwable`. They are uniformly recorded as:

```java
public record TaskError(
        String code,        // business error code, may be null
        String type,        // exception class name
        String message,
        boolean retryable,
        String stackTrace   // optional, truncated
) {}
```

Local mode may additionally save a `transient Throwable cause` for debugging, but the semantic fields of JoinResult are consistent.

### 2.5 Payload / Result codec

- **Java native deserialization is forbidden** (`ObjectInputStream`).
- `Codec` SPI: `encode(value, type)` / `decode(bytes, type)`; Jackson CBOR by default,
  JSON optional. Types come from the `inputType` / `resultType` of the handler registry, and arbitrary polymorphic types are not accepted.
- Payload/result sizes have upper limits (`maxPayloadBytes` / `maxResultBytes`); exceeding them is handled as fatal,
  preventing a single message from blowing up Redis memory.
- The local adapter may use `DirectPayload` (object references) without mandatory serialization; the distributed adapter must encode.
  This is transparent to API callers.

## 3. Fork / Join semantics

### 3.1 ForkOptions

```java
public record ForkOptions(
        String name,                 // display / troubleshooting only
        ResultMode resultMode,       // NONE | AGGREGATE | PER_TASK
        Duration retention,          // retention period for state/results after the fork reaches a terminal state (counted from the settle moment)
        int maxTasks,                // hard cap against unbounded growth; once full, submit is rejected and the caller splits into multiple chunk forks (see `docs/13` §7)
        boolean includeLinkedResults,
        Map<String, String> tags
) {}
```

`ResultMode`:

| Mode | Storage | Capabilities |
|---|---|---|
| `NONE` | Results are not stored | Only completion/failure counts matter; the most memory-saving |
| `AGGREGATE` | Store every successful result | `join()` returns the result list, which can be merged |
| `PER_TASK` | Storage is the same as `AGGREGATE` (each individual result is persisted separately anyway) + a per-task completion signal | Additionally supports `submitTracked` returning a `TaskHandle`, allowing waiting for a single result without waiting for the whole batch join; the difference lies in the signal and the handle, not in storage |

Default is `AGGREGATE` (decided; `NONE` is explicitly enabled). An empty fork is legal. Retention defaults to **24h** and can be overridden by `EngineConfig.defaultForkRetention` / `ForkOptions` (decided).

### 3.2 submit

Single-task options (guidance: everything that can default is nullable and built with a builder; for deadline/tags see the resolution chain below):

```java
public enum Priority { LOW, NORMAL, HIGH }

public record TaskOptions
        Map<String, String> tags    // nullable: propagated with the envelope (for routing predicates / context tags)
) {}
```

Final retry-policy resolution chain (fixed at submit time and written into the envelope; the worker executes according to the envelope): `TaskOptions.retryPolicy` (single-task override) ?? `TaskType.retryPolicy` ?? `EngineConfig.defaultRetry`. Override values must be within the engine's limits (exceeding them is rejected at submit time, preventing unbounded retries of a single task); the fingerprint only governs the type's default policy, while instance policies travel with the envelope and do not enter the fingerprint.

Priority semantics: it only affects the order of claiming within the same queue (higher priority is claimed first); it does not affect the `sequence` ordering of results (still submission order), nor does it preempt in-flight tasks. The Redis implementation uses priority lanes (high/normal/low three streams lane-claimed), and the local implementation uses tiered queues; whether the potential starvation of low-priority lanes under strict priority warrants weighting is left to be decided after the §9 load test.
`deadline` resolution chain: `TaskOptions.deadline` (absolute time) ?? submit time + `TaskType.defaultTimeout`; the expiry semantics are unchanged (§3.9: if already expired before execution, `onStart` disposes of it according to the timeout policy; during execution it provides the remaining time and can interrupt).
`tags` are propagated with the envelope: routing predicates can read them and `TaskContext.tags()` can see them; they are only passed through and filtered on, and are not automatically included in metric dimensions (to prevent high cardinality).

```java
public interface Fork<R> extends AutoCloseable {
    ForkId id();

    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input);
    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions options);
    <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> type, I input);

    void link(Fork<?> child);          // extension item, not implemented in v2.0 (§3.6)
    void seal();

    JoinResult<R> join(Duration timeout);
    JoinResult<R> join(Duration timeout, JoinOptions options);

    ForkStatus status();
    void cancel();

    @Override
    void close();   // seal only, does not block
}
```

- Only the `OPEN` state can submit; after seal, `ForkClosedException` is thrown.
- Submission itself is not an idempotent operation: if the caller times out and retries before receiving a reply, it may submit duplicates. For idempotency, pass
  `TaskOptions.idempotencyKey` (deduplicated within `apply` by `(forkId, key)`, and a duplicate submit within retention returns the existing `TaskRef`);
  if not passed, the system generates a UUIDv7 `taskId`, which guarantees uniqueness only and does not prevent duplicates.
- `sequence` is allocated monotonically by the ledger and is used to order join results.
- `submitTracked` requires `resultMode == PER_TASK`, otherwise `UnsupportedOperationException`.
- Submission must satisfy the persistence invariant: **before or at the same time as the message becomes visible in the broker, the fork pending has already been incremented**.
  This operation is performed by `ForkLedger.onSubmit` generating a `TransitionPlan` containing `Enqueue`, which is then
  atomically persisted by `TaskBackendOps.apply`; there is no second transaction of "commit to the ledger and then enqueue".

Submit timing. ForkId persistence convention: callers should persist `ForkId` into business storage, and when cross-process join recovery is needed, combine it with the later attach extension; orphan forks that nobody joins expire naturally via retention.

```mermaid
sequenceDiagram
    participant App as App code
    participant Fork as Fork handle
    participant Ledger as StandardForkLedger
    participant Ops as TaskBackendOps.apply
    participant Q as Broker queue (stream)
    participant Sup as Supervisor
    App->>Fork: submit(type, input, options)
    Fork->>Ledger: onSubmit(envelope)
    Ledger->>Ops: snapshot(fork, projection: fork head + idempotency-key lookup present)
    Ops-->>Ledger: ForkSnapshot(version, state, pending...)
    Ledger->>Ledger: LedgerPolicy computes plan
    Note over Ledger: CreateFork(first time)? / SetTask(QUEUED, seq, idemKey)<br/>UpdateFork(pending++/submitted++) / Enqueue(envelope)
    Ledger->>Ops: apply(plan, guard=REQUIRED, criticalWrite=true)
    Ops->>Ops: one atomic step: verify version + write counts/task records
    Ops->>Q: XADD envelope (completed in the same step as the counts)
    Ops-->>Ledger: ApplyResult(version, sequence)
    Ledger-->>Fork: TaskRef(taskId, sequence)
    Fork-->>App: return TaskRef (message already visible, pending already incremented)
    Fork-xSup: same-process synchronous signal: ready 0→1 (triggers demand evaluation, §5.2)
    Note over Fork,Sup: in local mode submit directly triggers the signal in the diagram above;<br/>in the distributed case across processes it is discovered by reconciliation polling
```

`TaskEngine` also has two **single-task convenience methods**. They are not a new execution model, just shorthand for fork/join:

```java
public interface TaskEngine extends AutoCloseable {
    <R> Fork<R> fork(ForkOptions options);
    Fork<?> attach(ForkId forkId);   // extension item, not implemented in v2.0

    <I, O> TaskRef dispatch(TaskType<I, O> type, I input);          // fork + submit + seal, does not wait
    <I, O> O call(TaskType<I, O> type, I input, Duration timeout);   // the above + join + the sole result
}
```

| Method | Semantics | Blocking |
|---|---|---|
| `fork.submit(...)` | Place a branch into a fork that is still OPEN | No |
| `engine.dispatch(...)` | Single-task fork, sealed immediately after submission, result not cared about | No |
| `engine.call(...)` | Single-task fork: submit, seal, join, require success and take the sole result | Yes |

`call` blocks the **caller's slot** (for example an orchestration task's slot), not the worker slots of the called engine.
Therefore a synchronous pipeline of "one engine per step, independent concurrency per step" can be chained together with `engine.call`
(see  Q2); for automatic continuation that does not occupy a slot, see the optional
`12-pipeline-and-chain.md`.

### 3.3 seal

- Idempotent: sealing repeatedly has no side effects.
- Semantics: closes the fork boundary; no more submits are accepted afterwards.
- If pending is already 0 at seal time, settle immediately.
- Mutually exclusive with concurrent submit: `submit` and `seal` judge state serially within the same `apply`, and whoever arrives first wins — if submit wins first, seal only closes the door (`SEALED`); if seal wins first, submit throws `ForkClosedException`. There is no window of "after judging pending=0, a submit sneaks in" (see `docs/13` §3).

### 3.4 join

- `join()` **automatically seals** by default (`JoinOptions.autoSeal=true`). This avoids empty-batch polling guesswork: once join starts, the boundary is determined.
- Wait until `pending == 0` or a failure policy/timeout triggers.
- **Repeatable**: the fork retains state and results within retention, so it can be joined multiple times and multiple waiters can join in parallel.
- A timeout returns **partial results**: `JoinState.TIMED_OUT` + the `pending` count; afterwards it can be joined again.
- Retention is counted from the fork's terminal state (`DONE`/`CANCELLED`, i.e. the settle moment); on expiry the whole group is deleted, and afterwards join returns `EXPIRED`. A fork that has not settled is not deleted this way (tasks may still be running) and is guarded against leaks by a creation-start cap/alerts. `DONE` represents only the fork's terminal state: within retention, task records are retained in full and are not deleted individually.
- Empty fork: seal + join returns `COMPLETED` immediately, without waiting.

`JoinOptions`:

```java
public record JoinOptions(
        FailureMode failureMode,  // FAIL_FAST (default) | WAIT_ALL
        boolean autoSeal,         // default true
        boolean cancelOnTimeout,  // default false
        boolean includeLinked
) {}
```

`JoinResult`:

```java
public record JoinResult<R>(
        ForkId forkId,
        JoinState state,               // COMPLETED | COMPLETED_WITH_FAILURES | CANCELLED | TIMED_OUT | EXPIRED
        List<TaskResult<R>> results,   // ordered by sequence
        List<TaskFailure> failures,
        List<TaskId> cancelled,
        long pending,
        Duration elapsed
) {
    public boolean succeeded();
    public JoinResult<R> requireAllSucceeded();   // throws TaskFailedException if there are failures
    public <T> T gather(Function<List<R>, T> merger);
}
```

`FAIL_FAST` is the default (user-decided): at the moment **any task enters a terminal failure** (a fatal failure, or a retryable exception exhausting `maxAttempts` into the DLQ), the current snapshot is returned immediately (`state=COMPLETED_WITH_FAILURES`, `pending` may be >0) — a single retryable exception (that has not yet exhausted its attempts) does not trigger it. The remaining tasks keep running and are not automatically cancelled; `cancelOnTimeout=false`, and whether to `cancel()` is decided by the caller. `WAIT_ALL` is optional: collect all failures and return only after all reach terminal states; enable it when a complete failure profile is needed.

### 3.5 Results

```java
public record TaskResult<R>(
        TaskId taskId, String type, long sequence, int attempts,
        R value, Instant startedAt, Instant finishedAt) {}

public record TaskFailure(
        TaskId taskId, String type, int attempts,
        TaskState state, TaskError error, Instant failedAt) {}
```

- Results are ordered by `sequence` before being handed to `gather`, so aggregation is deterministic.
- Results are not a stream: v2.0 reads them in one shot; streaming results are left to a later `ResultSink` extension.
- Storage and retrieval of `AGGREGATE`: on each success, `AppendResult(sequence, typeId, bytes)` is persisted into the result store within the same plan as `onSucceed` (Redis results list / JDBC `iw_result` rows); `join`, after a terminal state or a timeout snapshot, reads them back in pages via `results(fork, afterSequence, limit)`, decoding each one by its `TaskType.resultType` and ordering them into a list by `sequence` (submission order). Child fork results are by default not mixed in (§3.6). Totals are controlled by `maxResultBytes`/`maxTasks`/retention, and oversized batches are split into chunks (see `docs/13` §7).

### 3.6 Linking child forks (structured fork) [extension reservation, not implemented in v2.0]

> This section is an extension design archive: the v2.0 core does not implement `forkChild`/`Fork.link`, `pending` counts only tasks and not link obligations, and cancellation does not do subtree recursion. The reason is given in  (pipeline first, complexity disproportionate to the benefit). Implement according to this section's semantics when enabling it.

Two ways:

1. `ctx.forkChild(options)` inside a handler: creates a child fork and adds a link obligation on the **current fork**.
2. External `parent.link(child)`: both forks must be in the same engine (v2.0).

Semantics:

- A link increments the parent fork's `pending` by 1; when the child fork settles it decrements by 1.
- Therefore the parent's join automatically waits for all linked child forks, without polling and without a special "chain pool" type.
- Parent cancellation by default recursively cancels children (`LinkOptions.propagateCancel=true`).
- A child fork's failure by default does **not** automatically fail the parent; it counts only as link completion; the parent's JoinResult exposes it through
  `linkedFailures`. Use `LinkOptions.failParentOnChildFailure` when "child failure means parent failure" is needed.
- Child results are by default not merged into the parent's results (to avoid implicit large memory); when `includeLinkedResults=true`, they are returned
  by fork hierarchy.
- Cross-engine dependencies are not borne by links: a handler may submit to another engine and the caller joins each separately;
  or an orchestration task waits explicitly.
- "Automatically dispatch the next stage after the current task reaches a terminal state" is not borne by links, but provided by the optional pipeline module:
  a chain instance is a chain fork, and the next level's enqueue and the current terminal state are persisted in the same `apply(plan)`;
  the same-storage mode requires each stage to share the same `TaskBackendOps` storage, and cross-service goes through an outbox in phase two.
  See `12-pipeline-and-chain.md`.

### 3.7 State machine

Fork:

```
                 submit / link
                       |
   create --> OPEN ----+---- seal ----> SEALED ---- pending == 0 ----> DONE
               |                         |
               |                         |
               +---------- cancel ------+-----> CANCELLED
                                                  |
                                    retention expiry --> EXPIRED (records deletable)
```

- States only move forward, never backward.
- `DONE` and `CANCELLED` are both terminal states; `DONE` may carry a failure count.
- `pending` is an obligation count: tasks (including tasks being retried) + links (v2.0 counts only tasks). Retries do not reduce pending;
  only a terminal state (success/failure/cancellation/dead-letter) reduces it.

Task:

```
                 claim
   QUEUED ----------------> RUNNING ---- success ----> SUCCEEDED
     ^                        |
     |                        +-- retryable & attempts left --> QUEUED (delayed, attempt+1)
     |                        |
     +-- cancel -------------+-- fatal / attempts exhausted --> FAILED / DEAD_LETTERED
                              |
                              +-- cancel --> CANCELLED
```

- Every transition must be **idempotent** and carry `attempt` fencing: completion results from stale attempts must be ignored.
- Once a terminal state is reached, execution is no longer allowed (checked against the ledger at claim/start).

### 3.8 Cancellation

- `fork.cancel()` (fork-level): the fork is immediately set to `CANCELLED` (terminal state, does not wait for pending to reach zero), and within the same plan unstarted tasks in the queue are batch-set to `CANCELLED` and their counts settled, while running tasks are marked `cancelRequested` and interrupted on a best-effort basis.
- `TaskHandle.cancel()` / `engine.cancel(forkId, taskId)` (task-level): cancels only a single task; if unstarted, it is likewise set to a terminal state and settled; if running, only `cancelRequested` is marked, and `pending` is decremented only when it truly reaches a terminal state.
- Already-produced side effects are not waited for; `JoinResult` returns completed successful results and the cancellation list.
- Terminal-state first-writer-wins: a successful result completed only after cancellation is **not written to results and does not increase counts**;
  the message is acked directly; results that succeeded before cancellation are retained.
- `awaitQuiescence(timeout)` (optional) is used by operations to wait for cleanup to finish; it does not block join's return.

### 3.9 Timeout and lease

- **Lease/visibility timeout**: crash detection, not a business timeout.
- **Deadline/timeout**: the business timeout, recorded in the envelope; on expiry the handler is interrupted
  and handled according to the retry policy.
- Long-running tasks are renewed automatically by the runtime; after a worker crashes, renewal stops and the message is reclaimed after visibility expires.
- Attempt fencing guarantees: after being reclaimed, the original worker's late result does not pollute the ledger.

### 3.10 Retry

- `RetryPolicy` by default belongs to the TaskType (code); a single-task override is fixed into the envelope according to the §3.2 resolution chain, and when a worker's execution fails, the count and backoff are computed according to the policy in the envelope.
- Backoff: exponential + jitter, `attempt` starts from 1, and `maxAttempts` includes the first execution.
- Retries write `visibleAt` via the plan of `ForkLedger.onRetry` and persist a delayed copy in the same `apply`, without blocking the worker; explicit delayed tasks
  use `DelayScheduler`, and everything ultimately lands in `TaskBackendOps.schedule`. Delayed copies are persisted on the ledger side and do not depend on in-process timers; when there is no scheduler node, expired copies do not advance.
- Exceeding `maxAttempts`: `FAILED`, optionally written to the dead-letter queue (written by default).
- Retrying tasks still count in the fork's pending, so join will not appear "falsely idle" during a retry window.

### 3.11 Routing: multi-engine dispatch (RoutedEngine)

The `Composite` scenario (large/small task shunting) is borne by a routing facade in core: `RoutedEngine` dispatches submits to the target `TaskEngine` according to a `RoutePredicate` that is **registered by TaskType, first-match in registration order**; with no match it falls back to the mandatory fallback engine; if a rule throws, submission fails fast and does not degrade into misdelivery.
The router does not own engines and does not start threads; each target engine keeps its own queue/concurrency/spawn mode.
The number of target engines is not limited to two (size shunting is merely an example); any number of tiers can be hung by rules.
Every rule must have a stable `ruleId`; routing is evaluated only once, at submission, and `RouteDecision{ruleId, targetQueue}`
is written with the task into the envelope and persisted into the ledger in the same `apply` (retries/reclaims do not re-evaluate),
and can be queried through `TaskRef`/`JoinResult`, with `router.explain(...)` able to reproduce the decision.
The facade exposes `dispatch`/`call`/`explain` and `fork(...)`, which returns an aggregate `RoutedFork`: submits are routed individually into lazily created sub-forks on the target engines (each decision persisted as above), `seal` fans out to every sub-fork, and `join` waits for all sub-forks and merges results/failures/cancelled in router-level submit order (state precedence EXPIRED > CANCELLED > TIMED_OUT > COMPLETED_WITH_FAILURES > COMPLETED; `failureMode` is passed to each sub-fork but does not shorten the aggregate wait). The aggregate handle's id is not a ledger fork id. There is no cross-engine atomicity: a crash mid-batch can leave submitted tasks running while the rest is lost, bounded only by `TaskOptions.idempotencyKey`.


**One engine, one type (default rule)**: the default engine serves exactly one task type, enforced at construction. Slots, priorities and claim order are queue-global, so multiple types in one engine would let one type starve another with no fairness mechanism to stop it; isolation is achieved by topology (separate engines/queues per type, composed via routing or the outbox relay target). A multi-type engine variant with per-type slot reservation is a possible later extension.

## 4. SPI layering

In v2, backends are in two tiers: at the task level there is only one interface, `TaskBackendOps` (mandatory), and at the worker level there is additionally `WorkerBackendOps` (the interface is mandatory, a local default implementation is built in; see §4.7).

Core keeps four semantic interfaces, `TaskBroker` / `ForkLedger` / `DelayScheduler` / `SignalBus`,
each of which has a **shared standard implementation** that translates semantics into `TaskBackendOps` calls:

```
Worker / Fork / Join
        │
        ├── StandardTaskBroker        ─┐
        ├── StandardForkLedger         │
        ├── StandardDelayScheduler     ├──> TaskBackendOps
        └── StandardSignalBus         ─┘
                                            ▲
                              LocalTaskBackendOps / RedisTaskBackendOps / JdbcTaskBackendOps
```

- `StandardForkLedger` is the sole fork/join state machine (`LedgerPolicy`).
- The four interfaces serve code division of labor, testing, and diagnostics, and are **not each reimplemented per backend**.
- A new backend author only needs to implement `TaskBackendOps`, and assembly is then done by `StandardEngineBackend.of(ops)`.

```java
public interface EngineBackend extends AutoCloseable {
    TaskBackendOps ops();
    WorkerBackendOps workers();

    TaskBroker broker();
    ForkLedger ledger();
    DelayScheduler scheduler();
    SignalBus signals();

    BackendCapabilities capabilities();
}
```

### 4.0 TaskBackendOps (the sole backend SPI)

```java
public interface TaskBackendOps extends AutoCloseable {
    // delivery
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);
    void ack(Delivery delivery);
    void nack(Delivery delivery, NackAction action);

    // state (projection read: transition paths take only the fork head + this step's task; full read only for status/join finalization)
    ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection);
    default ForkSnapshot snapshot(ForkId fork) {
        return snapshot(fork, SnapshotProjection.full());
    }
    ApplyResult apply(TransitionPlan plan) throws ConflictException;
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);

    // delay and wake-up (optional capability, polling/no-op by default)
    void schedule(DelayedEnvelope envelope, Instant dueAt);
    default Subscription watch(String channel, Consumer<String> listener) {
        return Subscription.NOOP;
    }
    default void publish(String channel, String event) {}

    BackendCapabilities capabilities();
}
```

Projection parameters (`tasks`/`idempotencyKeys` being `null` means all tasks, and an empty set means do not read task records; transition paths are forbidden from defaulting to a full read):

```java
public record SnapshotProjection(
        Set<TaskId> tasks, Set<String> idempotencyKeys, boolean includeChildren) {
    public static SnapshotProjection forkOnly() { return new SnapshotProjection(Set.of(), Set.of(), false); }
    public static SnapshotProjection task(TaskId id) { return new SnapshotProjection(Set.of(id), Set.of(), false); }
    public static SnapshotProjection full() { return new SnapshotProjection(null, null, true); }
}
```

The shapes of the snapshot and task records (the task hash in code is exactly this, see `docs/13` §1):

```java
public enum TaskState { QUEUED, RUNNING, READY, SUCCEEDED, FAILED, CANCELLED, DEAD_LETTERED }

public record TaskRecord(
        TaskId taskId, TaskState state, int attempt, long sequence,
        String typeId, String idempotencyKey,           // judgment-key component
        TaskError error, Instant visibleAt,
        String owner, Instant startedAt, Instant finishedAt) {}

public record ForkSnapshot(
        ForkId forkId, long version, ForkState state,
        long submitted, long pending, long succeeded, long failed, long cancelled, long links,
        long nextSequence, int maxTasks, ResultMode resultMode,
        Instant createdAt, Instant settledAt, ForkId parent,
        Map<TaskId, TaskRecord> tasks,                  // projection subset (all when full)
        Set<ForkId> children) {}                        // present only when includeChildren
```

`TransitionPlan` is an atomic transition already computed by core and contains no business decisions:

```java
public record TransitionPlan(
        ForkId fork,
        long expectedVersion,
        VersionGuard guard,          // REQUIRED=version check; SKIP=no check (completion-type)
        boolean criticalWrite,       // writes including Enqueue/seal: the backend performs replica confirmation according to configuration (Redis WAIT, waits for 1 by default)
        long sequence,
        List<Mutation> mutations
) {}

public enum VersionGuard { REQUIRED, SKIP }

public sealed interface Mutation {
    record CreateFork(ForkSpec spec) implements Mutation {}
    record Enqueue(Envelope envelope) implements Mutation {}
    record SetTask(TaskId task, TaskState state, int attempt, TaskError error,
                   Instant visibleAt, Instant finishedAt, String owner,
                   Instant startedAt, boolean cancelRequested) implements Mutation {}
    record ScheduleDelayed(Envelope envelope, Instant dueAt) implements Mutation {}
    record AppendResult(long sequence, TaskId task, Object result) implements Mutation {}
    record UpdateFork(ForkState state, long pendingDelta, long succeededDelta,
                      long failedDelta, long cancelledDelta, long submittedDelta,
                      long linksDelta, Instant settledAt) implements Mutation {}
    record WriteDeadLetter(Envelope envelope, TaskError error) implements Mutation {}
    record LinkChild(ForkId child) implements Mutation {}   // enabled in the extension phase, this phase does not produce this mutation
    record CancelSubtree(TaskError reason) implements Mutation {}
}
```

```java
public record ApplyResult(long version, long sequence) {}

public record Completion(Delivery delivery) {}
```

`LedgerPolicy` is a pure function inside core: given a `ForkSnapshot` and an event as input, it outputs a
`TransitionPlan`. It depends on no backend types.

Contract:

- `apply` must atomically apply the entire plan. **Version checking is split by transition type (to resolve high-concurrency conflicts, see `docs/13` §5)**: structural transitions (create/submit/seal/link/fork.cancel, `guard=REQUIRED`) check `expectedVersion` and throw `ConflictException` on mismatch, and `StandardForkLedger` re-projects the snapshot and recomputes the plan (bounded retries + jittered backoff); completion-type transitions (onStart/onSucceed/onRetry/onFail and single-task cancel, `guard=SKIP`) do not compare the fork version — their correctness is guaranteed by re-checking inside apply: attempt fencing, terminal-state checking, atomic count increments (`pendingDelta`, etc.), and settle judged in the same script after the increments; when preconditions are unsatisfied, a domain result (`STALE`/`DUPLICATE`/`SKIP_*`) is returned rather than a conflict exception. `version` still increments on every successful apply (preserving CAS continuity for structural transitions), and the metric `worker.apply.conflicts` counts only REQUIRED.
- **Version increment rule**: after every successful `apply`, the fork's `version` +1 (`SKIP` plans also increment, they just skip the comparison); a failed apply does not increment. Pure delivery actions (claim/renew/ack, delayed promotion) do not change version. Only when a `REQUIRED` plan collides with an already-incremented version using a stale `expectedVersion` does it need to re-read and recompute (see `docs/13` §5).
- **snapshot defaults to a projection read and does not read all tasks**: each `LedgerPolicy` step needs only the fork counts/state + the task records involved in this step, and the backend returns them according to the projection (a full snapshot is used only for `status()`/join finalization). A full read under a large fork is O(n)/step and is forbidden as the default path for state transitions (see `docs/13` §4).
- `snapshot` of an unknown fork returns an empty OPEN snapshot with `version=0`; the plan of the first `apply`
  contains `CreateFork`, and the backend creates the fork record. `createOrGet` also goes through the same path.
- `sequence` is allocated by `LedgerPolicy` from the snapshot's `nextSequence` and written into the plan;
  the return order of `onSubmit`/`onSucceed` is governed by it, and `apply` no longer guesses on its own.
- `submit`'s `pending++` and enqueue (`Enqueue`) are within the same plan and are not allowed to be split into two.
- `complete`'s terminal state, result, counts, and settle are within the same plan.
- `retry`'s `visibleAt` and attempt/error are within the same plan.
- `fail`'s terminal state, DLQ, and counts are within the same plan.
- `claim` is the sole entry point for acquiring execution rights; leases, attempts, and renew/reclaim are implemented by the backend.
- Lifecycle hooks execute after `complete/retry/fail` has been persisted and before `ack`.

### 4.0.1 Standard implementations

| Core component | Responsibility |
|---|---|
| `StandardTaskBroker` | `claim/renew/ack/nack` delegate directly to `TaskBackendOps` |
| `StandardForkLedger` | read `snapshot` → `LedgerPolicy` computes the plan → `apply`; conflict retry |
| `StandardDelayScheduler` | delegates to `TaskBackendOps.schedule`; used for explicit delayed tasks |
| `StandardSignalBus` | delegates to `watch/publish`; degrades to polling when unsupported |

```java
final class StandardTaskBroker implements TaskBroker {
    private final TaskBackendOps ops;

    public Delivery claim(ClaimRequest request) { return ops.claim(request); }
    public void renew(Delivery delivery) { ops.renew(delivery); }
    public void discard(Delivery delivery) { ops.ack(delivery); }
    public void complete(Completion completion) { ops.ack(completion.delivery()); }
    public void nack(Delivery delivery, NackAction action) { ops.nack(delivery, action); }
}
```

```java
final class StandardForkLedger implements ForkLedger {
    private final TaskBackendOps ops;
    private final LedgerPolicy policy;

    public long onSubmit(ForkId fork, Envelope envelope) {
        return retryOnConflict(() -> {
            ForkSnapshot s = ops.snapshot(fork, projectionFor(event));  // projection read: fork head + this step's task
            TransitionPlan plan = policy.planSubmit(s, envelope);
            return ops.apply(plan).sequence();
        });
    }

    // onStart/onSucceed/onRetry/onFail/seal/cancel/link likewise:
    // snapshot -> policy.planXxx -> apply -> Completion
}
```

> Implementing a "distributed backend" = implementing one `TaskBackendOps`.
> For example Redis = `RedisTaskBackendOps`, SQL = `JdbcTaskBackendOps`, local = `LocalTaskBackendOps`.
> There is no need for per-backend copies of the four components such as `RedisTaskBroker` / `RedisForkLedger` / `JdbcTaskBroker`.
> Replacing only the broker (e.g. Kafka) while leaving state elsewhere loses the atomic boundary of submit/complete,
> and an outbox is still needed, or state and delivery must be placed in the same backend.

### 4.1 TaskBroker

```java
public record Delivery(Envelope envelope, String deliveryId, int deliveryCount, String consumerId) {
    /** Effective attempt for fencing: newer of envelope attempt and delivery count. */
    public int effectiveAttempt() { return Math.max(envelope.attempt(), deliveryCount); }
}

public interface TaskBroker extends AutoCloseable {
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);
    void discard(Delivery delivery);   // SKIP: discard the delivery: already disposed of, no further delivery needed
    void complete(Completion completion); // normal finalization: clear the delivery registration (underlying ops.ack)
    void nack(Delivery delivery, NackAction action);
    BrokerStatus status();
}

public record BrokerStatus(
        String queue, long ready, long inFlight, long delayed, long deadLetters) {}
```

`BrokerStatus` is the **broker-side** queue numbers (ready count / in-flight count / delayed count / dead-letter count), not fork/task state —
the latter belongs to `ForkLedger.snapshot()/status()`; the outward-facing `EngineStatus` aggregates both together with worker counts.

Contract:

- **Pull model, not listener/subscribe**: workers actively `claim`, and the broker does not call back into business code;
  subscription/broadcast is used only for `SignalBus` (join wake-up, cancellation).
- `claim` is **at-least-once**: duplicate deliveries are possible.
- Naming: `discard(Delivery)` and `complete(Completion)` deliberately do not reuse the same `ack` overload name. The former is the discarding of a delivery after `onStart` judged `SKIP_*` (do not execute, clear the delivery registration directly), not `onStart` itself; the latter is the finalization cleanup after the ledger has written the terminal state/delayed copy and the hooks have run (i.e. removal from processing). The underlying `TaskBackendOps.ack(Delivery)` is a single one whose semantics are uniformly "clear the delivery registration", and it is not renamed.
- After `ack` there is no further delivery (under the normal fault model).
- `nack(RETRY, delay)` must first turn the message into a persistent delayed copy before discarding the current delivery;
  `nack(DEAD_LETTER)` must persist the dead letter.
- `renew` extends the lease; if it is not called, the message may be reclaimed after the lease expires.
- **Submission does not go through the broker**: the plan of `ledger.onSubmit` contains `Enqueue`, guaranteeing that pending++ and
  enqueue are atomic. The broker is responsible only for claiming and ack.
- **Invariant**: messages in the broker and pending counts in the ledger must not be inconsistent for long.
  Messages of terminal-state tasks can be safely discarded.
- **There are only three kinds of callers**: the worker loop (`claim`/`ack`), the background renewer (`renew`), and state/demand observers (`status`); producer submission and handler code do not call the broker directly. Retry/terminal failure goes through the ledger plan and then `ack`; the main path does not go through `nack`.

### 4.2 ForkLedger

The authoritative state machine, i.e. v2's **task management component**.

**What the Ledger (data) looks like** — each fork has three parts in the ledger; for the physical forms see `02` §2 / `03` §2:

```
Ledger(forkId)
├── Fork head: state / version / submitted/pending/succeeded/failed/cancelled/links counts
│            nextSequence / maxTasks / resultMode / retention expiry time / parent·children
├── Task records ×N: one row per task (state/attempt/sequence/typeId/idempotency key/error/visibleAt/owner/start-stop times)
│            stores state only, not payload (payload is in the broker's envelope)
└── Results: one row per successful result, with sequence (empty in NONE mode)
```

**Division of labor among the three (the same-named three layers)**: the data layer is the **Ledger** itself; the **`ForkLedger` interface + `StandardForkLedger`** is the bookkeeping window
(`onSubmit/onStart/onSucceed/onRetry/onFail/seal/cancel`, first a projection read, then compute the plan, then `apply`);
**`LedgerPolicy`** is the pure-function rulebook inside the window (snapshot+event → plan, no IO). The window and the rulebook are both in core and written only once;
the backend provides only `snapshot/apply/results` persistence (Redis hash/list, JDBC tables, local maps).
Fork-level and task-level belong to the same ledger and are updated atomically in the same `apply`, which is the reason they cannot be split into two components.
In-flight state (who claimed it, the lease) belongs to `TaskBroker`'s delivery state and is not managed here again.

Concrete implementation call chain (every transition is isomorphic; submission+completion are shown as an example):

```mermaid
sequenceDiagram
    participant C as Fork / Worker caller
    participant L as StandardForkLedger
    participant P as LedgerPolicy
    participant O as TaskBackendOps
    participant S as Ledger storage
    C->>L: onSubmit / onSucceed / onRetry / onFail
    L->>O: snapshot(fork, projection)
    O->>S: read fork head + this step's task records
    S-->>O: records
    O-->>L: ForkSnapshot
    L->>P: input snapshot + event
    P-->>L: TransitionPlan or SKIP/STALE judgment
    alt has plan
        L->>O: apply(plan)
        O->>S: atomically execute all mutations in one go
        S-->>O: ApplyResult(version)
        O-->>L: same as above
    end
    L-->>C: TaskRef / Completion / StartDecision
```

The unit of work is uniformly called **Worker** (not loop: an oneshot Worker's execution is only one round and has no resident-loop semantics), and its internal execution skeleton is do-while (§5.1).

```java
public interface ForkLedger {
    void createOrGet(ForkId id, ForkSpec spec);

    long onSubmit(ForkId fork, Envelope envelope) throws ForkClosedException;
    StartDecision onStart(Delivery delivery);
    Completion onSucceed(Delivery delivery, EncodedResult result);
    Completion onRetry(Delivery delivery, TaskError error, Instant dueAt);
    Completion onFail(Delivery delivery, TaskError error);

    void onCancel(ForkId fork, TaskId task, TaskError reason);
    boolean seal(ForkId fork);
    boolean cancel(ForkId fork, TaskError reason);
    void link(ForkId parent, ForkId child);   // extension item, signature retained as an archive in this phase

    ForkSnapshot snapshot(ForkId fork);   // full semantics (status/join finalization); internal transitions use projection snapshot
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);
    Subscription subscribe(ForkId fork, Runnable onSettled);
}
```

Contract:

- **The ledger stores state, not payload**: task input is in the broker's envelope (in the delayed copy during retries, and in the DLQ on failure); the ledger stores only fork/task state, counts, and optional results.
- `onSubmit`'s plan contains both `pending++` and `Enqueue`; the two must be atomic.
- `onStart` returns `PROCEED / SKIP_TERMINAL / SKIP_STALE / SKIP_CANCELLED`;
  on `PROCEED`, the same plan sets the task record to `RUNNING(attempt, owner=this instance key, startedAt)` — the ledger thereby knows who is running this task (the broker-side PEL consumer is the delivery-side version of the same information). The worker decides based on the return value whether to execute or `discard`.
- `onSucceed/onRetry/onFail` return `Completion`; after executing lifecycle hooks the worker
  hands it to `TaskBroker.complete(completion)`.
- `onSucceed` must, within the same plan, write the terminal state, the result, `succeeded++`, `pending--`,
  and settle as needed.
- `onRetry` writes attempt/error and `visibleAt` within the same plan; `pending` is unchanged.
- `onFail` writes the terminal state, DLQ, `pending--` within the same plan, and settles as needed.
- `apply` does optimistic concurrency by `expectedVersion`; on conflict, `StandardForkLedger` re-reads the snapshot,
  recomputes the plan, and retries a bounded number of times.
- `subscribe` provides only wake-up; waiters must **subscribe before reading the snapshot**, to avoid losing signals.
  When signals are unsupported it degrades to `joinPollInterval` polling.
- **Only three TaskBackendOps methods are used**: state transitions go through `snapshot + apply`, reading results goes through `results` (signals go through the optional `watch/publish`); `claim/renew/ack/nack/schedule` are not used — delivery belongs to `TaskBroker`, explicit delay belongs to `DelayScheduler` (retry delayed copies are persisted within `onRetry`'s plan).
- For a step-by-step example of which fields each step changes (a full 2-task fork) see .

### 4.3 DelayScheduler

```java
public interface DelayScheduler extends AutoCloseable {
    void schedule(DelayedEnvelope envelope, Instant dueAt);
    long pending();
}
```

- The retry path's `visibleAt` is already included in `ForkLedger.onRetry`'s plan;
- `DelayScheduler` is used for explicit delayed tasks, operations replay, and backends that need independent delayed storage;
- `StandardDelayScheduler` delegates to `TaskBackendOps.schedule`.

### 4.4 SignalBus

The runtime-internal **wake-up channel**: it is responsible only for promptly notifying/waking up whoever is waiting that "something happened"; it carries no tasks and stores no state (the authority is always the ledger). By default it can no-op and degrade to pure polling, with only the wake-up latency increasing.

```java
public interface SignalBus extends AutoCloseable {
    Subscription subscribe(String channel, Consumer<String> listener);
    void publish(String channel, String event);
}
```

Used only for wake-up and cancellation broadcast; **state is always governed by the ledger**. When pub/sub loses messages, polling provides the fallback.
`StandardSignalBus` delegates to `TaskBackendOps.watch/publish`; no-op by default.

**Per-task completion publish reservation (publish decided now, subscribe discussed later)**: channel naming
`fork:<forkId>/task:<taskId>/settled` (payload carries only small fields such as taskId/state), emitted by the backend at
the same point where `apply` persists the terminal state — Redis `PUBLISH`es inside the Lua script (in the same script as the terminal-state write, so a subscriber reading the ledger must see the terminal state),
locally it calls back outside the lock. The subscription side (`TaskHandle`'s future map) is not promised to be enabled in the v2.0 first release;
when it is enabled in the future, the same channel and `subscribe` are reused, without changing the backend interface.

### 4.5 Codec

```java
public interface Codec {
    String contentType();
    <T> byte[] encode(T value, Class<T> type);
    <T> T decode(byte[] bytes, Class<T> type);
}
```

### 4.6 Clock

Explicitly inject `Clock`, to facilitate testing timeouts, TTL, and backoff; clock synchronization is not assumed across distributed nodes,
and critical ordering is guaranteed by atomic operations on the storage side.

### 4.7 WorkerBackendOps (worker-level backend)

The task-level backend manages tasks, and the worker-level backend manages "who runs the tasks": starting/stopping workers, enumerating and counting workers.
For the interface's division of labor with the supervisor see ; key points:

- `WorkerSpec` passes data only (queue, kind, count, idempotency key, labels, backend-specific config such as image/namespace), not code/thread objects.
- Implementation trio: `LocalWorkerBackendOps` (core mandatory default: opens virtual threads), `K8sWorkerBackendOps` (optional module `task-engine-k8s`: creates Jobs / scales Deployment replicas up and down), `NoOpWorkerBackendOps` (externally managed mode: `spawnSupported=false`, `EAGER` expectations must fail-fast or explicitly degrade).
- `WorkerSupervisor` does only policy: computes the desired count by demand, calls `spawn/stop`, and periodically reconciles desired vs actual with `list()`; execution details (threads/Pods) are entirely in the worker backend.
- Security: spawn-type implementations may be enabled only on trusted nodes, with minimal RBAC; implicitly triggering Job creation from task messages is forbidden.
- **`K8sWorkerBackendOps` landing point** (fabric8, configuration includes namespace and template): `spawn(PERMANENT)` and `spawn(ONESHOT)` have **the same provisioning form: one Job = one worker** (the difference inside the Pod is only whether the loop persists, see §5.1); the Job name is deterministically generated from `idempotencyKey` (sanitized + hash suffix ≤63 characters), and if it already exists (`AlreadyExists`) the existing handle is returned directly — spawn retries are idempotent; thus the switch for a single worker is precisely controllable (which Job to delete, which worker to stop are both clear). `stop` = delete that Job (graceful termination relies on the pod lifecycle draining first, with task leases as the fallback). Scaling an existing Deployment's replicas up/down is not done by this backend (see the scale-down entry below). `list/stats` = list Pods by label (`iw2-queue`/`iw2-kind`) and map phase to `STARTING/RUNNING`; the resident form additionally reads Deployment status. When the K8s API is unavailable, spawn throws a backend exception and the supervisor retries reconciliation after backoff, rather than silently pretending success.
- **Install only on control nodes**: what installs `K8sWorkerBackendOps` is the command-issuing node (master/scaler engine); worker Pods and control nodes use **the same K8s assembly** (`K8sWorkerBackendOps`), except that when `role=WORKER` it no longer provisions new workers to the cluster; `LocalWorkerBackendOps` appears only in pure local mode (worker and engine in the same JVM, birthplace is a thread). When the Worker inside a Pod finishes running, the main program exits and the threads terminate along with it; there is no independent "close thread" action. An oneshot Pod's startup program starts the engine with `WORKER + LAZY + ONESHOT + JOB_BOOTSTRAP`, drains and exits when claim yields empty/timeout, `backoffLimit=0` for the Job (a Pod restart is not equal to a task retry — retries belong to the ledger), and `ttlSecondsAfterFinished` cleans up automatically.
- **Recycling and creation are symmetric, and both belong to `WorkerBackendOps`**: `spawn` creates a new worker, `stop(handle)` reclaims a worker (`GRACEFUL`=exit after drain, `ABORT`=stop immediately, relying on leases to reclaim in-flight tasks). Recycling has two paths: ① **supervisor-coordinated**: when the control node decides to scale down, the backend executes stop (locally close the thread / in K8s scale replicas or delete the Job); ② **worker self-destruction**: an oneshot worker exits the app itself after finishing its work (the Pod ends along with it and the Job is marked complete), with no stop call needed, and the backend sees it naturally disappear during `list()` reconciliation. What thread model is used inside a Pod is the worker program's own business and does not enter this interface.
- **Count reconciliation belongs to the backend**: the implementation source of `list()/stats()` is decided by the backend — K8s counts Pods, locally counts the thread registry, and the count ledger can also be placed in shared storage (Redis) for cross-replica atomic reservation; at the interface level they are all `WorkerBackendOps`'s `list/stats`, and the supervisor only calls it to verify, without connecting directly to K8s/Redis counts.
- **Spawn idempotency and counting (decided)**: the idempotency key is derived from `hash(queue|kind|target total|desired generation)` — retries of the same scaling intent keep the same key (deduplication), and a change in the desired state increments the generation by one and uses a new key; workers in the `STARTING` state count toward the actual number (preventing duplicate over-spawning during the startup gap), but one that is still not ready beyond the startup grace period (2 minutes by default, configurable) is removed from the actual count as a failure, alerted on, and re-spawned to fill the gap (stuck Pods are also cleaned up on the K8s side).
- **Capabilities are declared by kind**: `WorkerBackendCapabilities` must separately declare spawn/stop support for each kind. `K8sWorkerBackendOps` implements both increase and decrease for both kinds: PERMANENT is built in Job-per-worker form (the loop is resident inside the Pod), decreasing means deleting the corresponding Job, with switches precise to a single worker and not dependent on Deployment replica scaling.
- **Reconciliation of recycling**: regardless of which recycling path, the supervisor periodically verifies with `list()` that the worker is gone and treats it as reclaimed, and deviations between desired and actual are filled in the next reconciliation round — self-destructing exit is normal convergence, not an anomaly signal.
- **Two kinds, two recycling logics**: PERMANENT is **active** — when the supervisor decides to scale down/retire, it calls `stop` (locally close the thread, K8s does not implement this path), the object is resident and needs to be explicitly terminated; ONESHOT is **primarily self-destructing** — the worker exits itself after finishing one item/draining empty (thread termination or Pod completion), and `stop` intervenes only when stopping an unstarted spawn, force-stopping with ABORT, or cleaning up stuck handles.
- **Scale-down in the external Deployment form does not guarantee selecting an idle Pod** (the in-library Job-per-worker form has no such problem, see above): which Pod the Deployment controller picks to terminate is not under our control, so safety relies on termination handling in each Pod — upon receiving SIGTERM, first `pause` and stop claiming, drain in-flight work, then exit (`terminationGracePeriodSeconds` must be greater than the drain grace period); in-flight tasks that cannot drain in time and are force-killed go through lease reclaim. An optimization to pick handles by idle state is done separately only when "shrink only idle ones" is needed. Do not use StatefulSet to impersonate directed scale-down: it deterministically deletes by ordinal from large to small with stable, addressable Pod names, solving "which one to shrink" but not "whether it is idle", and one PVC per Pod is pure waste for stateless workers (the ledger is in Redis/JDBC).

## 5. Runtime

### Full-flow overview (Worker / Supervisor / EngineManager)

The complete chain of a task from submission to process exit (details in 5.1–5.3; this is the sole panorama here, and it prevails in case of conflict):

```
submit ──(apply enqueues, ready 0→1)──► this engine's supervisor receives the demand signal (synchronous/reconciliation)
  └─ list() before acting verifies the actual count ──► WorkerBackendOps.spawn(WorkerSpec)
        local: open a thread        K8s: one worker one Job
                                   │
        ┌──────────────────────────▼──────────────────────────┐
        │ Worker (unified do-while, kind only changes shouldContinue) │
        │ claim → onStart → handler → persist → complete/discard │
        │ finally: WorkerLifecycle.onExit(handle, reason)     │
        └──────────────────────────┬──────────────────────────┘
                                   ▼ back to supervisor decision:
              NORMAL/CRASH → count-1 → re-evaluate demand (spawn to fill if work remains, standby if none)
              RETIRED and all slots zero + nothing in flight → quiescence latch opens
                                   ▼
        EngineManager aggregates the latches of all engines → closeAll → (when exitWhenQuiesced) process exits
```

Responsibilities belong to only five parties, without crossing boundaries:

| Component | Manages | Does not manage |
|---|---|---|
| `Worker` | claim→execute→persist→clear delivery; reports its own exit in `finally` | closing the engine, deciding replenishment |
| WorkerLifecycle | slot birth/death events (started/exit+reason) | carrying task code |
| `WorkerSupervisor` (per-engine) | demand evaluation, spawn/stop decisions, count reconciliation and replenishment, quiescence announcement | spanning engines, connecting directly to K8s/Redis counts (goes through the backend's list) |
| `WorkerBackendOps` | worker birth and reclaim execution (threads/Pods), `list/stats` actual counts | deciding the desired count |
| `EngineManager` | multi-engine registration orchestration, latch aggregation, exit decisions, whole-ecosystem state view, shared client holding | touching single-task execution |

### 5.1 Worker

One virtual thread per concurrency slot. Claim timing (the call chain from one claim to execution completion; the corresponding pseudocode is below):

```mermaid
sequenceDiagram
    participant W as Worker slot thread
    participant B as TaskBroker
    participant L as StandardForkLedger
    participant H as TaskHandler
    participant S as Supervisor
    loop do-while(shouldContinue)
        W->>B: claim(timeout)
        alt got nothing (null)
            W->>W: PERMANENT keeps waiting / ONESHOT ends this round
        else got a Delivery
            W->>L: onStart(delivery)
            L->>L: projection snapshot judgment: terminal? cancelled? stale attempt?
            alt SKIP_TERMINAL/SKIP_CANCELLED/SKIP_STALE
                L-->>W: SKIP
                W->>B: discard(delivery) clears the delivery
            else PROCEED
                L-->>W: PROCEED (same plan already set RUNNING+owner)
                W->>W: build TaskContext + beforeExecute hook
                W->>H: handle(input, ctx) while executing the renewer refreshes the lease in the background
                alt returns success
                    H-->>W: result
                    W->>L: onSucceed → onSuccess hook
                else retryable exception
                    H-->>W: Retryable
                    W->>L: onRetry (state + delayed copy) → onRetry hook
                else terminal failure
                    H-->>W: Fatal/exhausted
                    W->>L: onFail (terminal state + DLQ) → onFailure hook
                end
                L-->>W: Completion
                W->>B: complete(completion) clears the delivery registration
                W->>W: afterExecute hook
            end
        end
    end
    W-xS: finally: WorkerLifecycle.onExit(handle, reason)
    Note over S: NORMAL→replenish or standby; RETIRED and all zero→quiescence latch
```

```java
// unified skeleton
try {
    do {
        if (paused) { parkBriefly(); }                 // pausing affects only claiming, not kind semantics
        Delivery d = broker.claim(claimTimeout);       // getting nothing also counts as completing one iteration
        if (d != null) {
            if (ledger.onStart(d) != PROCEED) {
                broker.discard(d);                     // the three SKIP scenarios
            } else {
                try {
                    O result = handler.handle(decode(d), context);
                    Completion c = ledger.onSucceed(d, encode(result));
                    lifecycle.onSuccess(context, result);
                    broker.complete(c);
                } catch (RetryableTaskException e) {
                    Completion c = ledger.onRetry(d, errorOf(e), backoff);
                    lifecycle.onRetry(context, e, nextAttempt);
                    broker.complete(c);
                } catch (Throwable t) {
                    Completion c = ledger.onFail(d, errorOf(t));
                    lifecycle.onFailure(context, t);
                    broker.complete(c);
                }
            }
        }
    } while (shouldContinue());   // PERMANENT: !(retiring||stopping); ONESHOT: always false
} finally {
    workerLifecycle.onExit(handle, exitReason());      // the one-time-per-slot-lifetime exit notification (§5.1 notification chain)
}
```

Key ordering:

0. **claim before onStart, and the order cannot be swapped**: claim is the broker's physical claim (which delivery is obtained is not known beforehand, and `onStart` needs the taskId/attempt in the delivery to check the ledger and judge execution rights); the decision on execution rights lies with the ledger — obtaining a delivery ≠ having the right to execute (it may already be terminal/cancelled/a stale attempt).
1. **Write the ledger terminal state/delayed copy/DLQ first, then ack**; this step is guaranteed atomic by `TaskBackendOps.apply`.
2. Lifecycle hooks execute after `onSucceed/onRetry/onFail` and before `ack`.
3. If a lost ack causes redelivery: `onStart` sees a terminal state/stale attempt → `discard`, without re-execution.
4. If execution completed but the ledger write failed: do not ack, the message is redelivered, and the retry is idempotent.
5. `submit` does not call the broker separately: the plan of `ledger.onSubmit` already includes the enqueue.

The kind of a Worker is decided by the request that created it and is reflected only in `shouldContinue()` (see §5.2):

- `PERMANENT`: `shouldContinue = !(retiring || stopping)` — loops indefinitely until retired/stopped, and blocks on claim when idle;
- `ONESHOT`: `shouldContinue = false` — the do-while runs only one round: if a delivery is obtained, it processes it (exits after persisting success/retry/failure),
  and if nothing is obtained (the demand was consumed by other slots within `claimTimeout`) it also exits. Whether to spawn a new slot again is the supervisor's decision based on demand and is unrelated to this Worker.
  A process-level one-shot worker (such as a K8s Job) additionally closes the engine and exits the process after the oneshot exits — this self-destruction path belongs to the worker side: when the Worker finishes running the thread terminates (the core's Worker itself), and this process's supervisor no longer spawns when there is no demand (LAZY convergence), and finally the app entry/starter's runner waits until quiescence and then `close()`s to exit the process; it goes through no `WorkerBackendOps.stop` — that is only the control side's stopping means.
  Notification chain: at spawn time the supervisor registers an exit callback for each slot, and the Worker thread callbacks the internal **WorkerLifecycle** callback `onWorkerExit(handle, reason)` in `finally`, atomically decrementing the active count — this is a worker-layer (once per slot lifetime) lifecycle event, belonging to a different layer from the per-delivery `TaskLifecycle.afterExecute` (once per task) and not mixed with it; `reason` distinguishes at least `NORMAL` (finished/drained empty) / `RETIRED` (retirement drain completed) / `CRASHED` (died with an exception), and the supervisor decides replenishment or convergence accordingly; the outward projection is `EngineEvent.WORKER_STARTED/WORKER_STOPPED`. A normal slot exit (not retired) only decrements and replenishes/stands by according to demand, triggering no finalization; only when the engine has entered the `retire()`/stop flow and the active slots return to zero with nothing in flight does the supervisor complete the quiescence latch (`awaitQuiescence` returns), waking the app entry thread waiting on it, which is responsible for `close()` — the loop thread itself does not close the engine. The conventional way to write the process entry: `main` does not bind a single engine directly, but binds an **EngineManager** — it internally binds the supervisors' aggregate latches of each engine according to the registry; after all engines have quiesced, the manager uniformly `close()`s and (when configured) hands over process exit, and `main` only needs to wait for the manager. It is neither the supervisor directly shutting down the process, nor something triggered by a Worker. In cross-process scenarios (the control side) there is no such callback, and Pod disappearance is observed via `list()` reconciliation.

### 5.2 Concurrency and WorkerSupervisor

The creation, survival, and destruction of threads/slots are policy decisions made by the engine-internal **WorkerSupervisor** (when to create, how many), while concrete start/stop/count/list execution goes through `WorkerBackendOps` (locally open threads, in K8s scale replicas or create Jobs, see §4.7): it manages only two things: **when to create slots (spawn mode)** and **at most how many slots (max slots)**.
**A fork is not a worker pool**: the concurrency cap belongs to the engine (`maxSlots`); a fork is only a batch boundary and does not start its own thread pool; if a parent task synchronously waits for a child task (`call`/child fork `join`), parent and child **must belong to different engines**, otherwise the parent occupies all slots waiting for the child while the child cannot obtain a slot and deadlocks.
As for which kind of worker is created, it is decided by the request initiating the creation, and the supervisor does not judge:

```java
public enum WorkerKind { PERMANENT, ONESHOT }

public enum SpawnMode { EAGER, LAZY }

```

The three settings (`EngineConfig`, see §6):

| Setting | Meaning | Default |
|---|---|---|
| `defaultWorkerKind` | The Worker kind used when automatically creating (eager initial pull / lazy demand) | `PERMANENT` |
| `spawnMode` | `EAGER`: filled to `defaultWorkerKind` at `start()`; `LAZY`: created only when there is a demand signal | `EAGER` |
| `maxSlots` | Upper limit on the number of Workers alive simultaneously in this engine (permanent idle slots + oneshot in-flight slots combined); `-1` means unlimited | Required (the builder's `concurrency(n)` is its alias) |

`Role`:

| Role | worker | can submit | can join |
|---|---|---|---|
| `FULL` | Yes | Yes | Yes |
| `PRODUCER` | No | Yes | Yes |
| `WORKER` | Yes | Yes (spawned inside a handler) | Yes |

Where does the demand signal come from: the supervisor sits on the **control-side engine (the primary producer/master)**, just as in local mode — this engine's `submit`, once enqueued, **synchronously triggers** its supervisor (an in-process method call), and this primary signal is backend-independent (both Redis/JDBC go through it first). With multiple primary-producer replicas, **each replica has its own supervisor and pulls only the volume it submitted itself, with no broadcast**: before acting, first verify the global actual count via `WorkerBackendOps.list()/stats()` (K8s counts Pods, Redis can also keep the count ledger in the backend, locally count the thread table), and spawn only the gap — verification itself is the gate against duplicate over-spawning. Periodic polling of the ready count serves only as a fallback reconciliation (existing backlog is naturally claimed by on-duty workers, and insufficient capacity is filled by reconciliation pulling, with convergence after a supervisor restart relying on it), and the period can be enlarged.
Note that demand is measured by **claimable tasks in the broker (ready)**, not by forks: a. creating a fork itself produces no demand (ready is still 0, and the ledger record is persisted only at the first submit's `CreateFork`); b. the moment the first submit's enqueue makes ready>0 is the demand arising point.
**Layering: a per-engine control-side component** — each `TaskEngine` has its own supervisor (managing the desired state and reconciliation of its own queue), and multiple engines in a process do not share one (there is no global singleton); a fork is only a submitted batch and does not start its own supervisor. A worker-only node does not run a cluster-level supervisor and only runs this process's Workers up according to bootstrap/EAGER (local slot replenishment is an engine-internal behavior).
The observer itself occupies no slot. Besides pulling up workers, the supervisor's responsibilities include three more: **recycling** (when the desired state drops/`retire()`/closing, stop and wait for disappearance), **periodic reconciliation** (`list()` verifies the actual state and replenishes crashed workers; when queue backlog exceeds current capacity, replenish by pulling according to demand — this is merely normal demand-driven behavior, and fork-handle join recovery still belongs to the attach extension). **Guarding the cap** (`maxSlots` and combination validation, verified before spawning).
Decision after a slot exits: `onWorkerExit` first decrements the active count, then branches by current state — when retiring/stopping, only check the quiescence condition (§5.1); when running, re-evaluate demand (read the ready backlog), spawn to fill any gap, or stand by if there is none (LAZY returns to zero). Across processes, the same decision is triggered by periodic reconciliation on the control side, with consistent logic and a different notification source: a K8s oneshot Pod exit has no callback, and the control side seeing the Pod disappear/Job complete in `list()` is equivalent to an exit event.
Explicit requests (`engine.requestWorker(kind)`) are used for
process-level scenarios such as Job bootstrap. The supervisor periodically reconciles desired vs actual with `WorkerBackendOps.list()` (desired vs actual, 30s period by default, configurable), and the K8s implementation is eventually consistent.

Worker creation and recycling:

```mermaid
flowchart TD
    subgraph Create["creation spawn —— control-side supervisor (primary producer)"]
        D1["demand: ready>0 or explicit requestWorker"]
        D2["first list() verifies the actual count, compute the gap"]
        D1 --> D2
        D2 -->|"local / in-process"| T1["LocalWorkerBackendOps: open a thread (= one Worker slot)"]
        D2 -->|"K8s ONESHOT"| J1["K8sWorkerBackendOps: create a Job (name derived from the idempotency key)"]
        D2 -->|"K8s PERMANENT"| J2["K8sWorkerBackendOps: create a Job (one worker one Job, resident loop)"]
    end
    subgraph RecycleP["recycle PERMANENT —— active (decision on the primary producer)"]
        P1["desired state drops / retire() / engine closes"]
        P1 --> P2{"does the backend support decreasing?"}
        P2 -->|"Local: close the thread (terminate after drain)"| P3["stop(handle, GRACEFUL)"]
        P2 -->|"K8s: not implemented yet"| P4["record only the desired-state drop, actual state not reduced<br/>relies on worker retire self-exit + deployment policy TBD"]
        P3 --> P5["list() confirms disappearance → reconciliation complete"]
    end
    subgraph RecycleO["recycle ONESHOT —— self-destructing (primary producer does not recycle)"]
        O1["Worker finishes one item / drains empty → thread terminates"]
        O1 --> O2["app waits for quiescence → close → process exits"]
        O2 --> O3["K8s: Pod Completed / Job complete"]
        O3 --> O4["control-side list() discovers disappearance = recycling complete<br/>create a new Job again if there is a gap"]
        OX["exception: stop=delete Job (force stop)<br/>in-flight relied on leases to reclaim"]
    end
    subgraph Exit["EngineManager exit aggregation"]
        E1["each engine's supervisor announces quiescence"]
        E1 --> E2["manager latch fully open → closeAll"]
        E2 --> E3{"exitWhenQuiesced configured?"}
        E3 -->|"yes"| E4["ExitHandler exits the process (main returns)"]
        E3 -->|"no"| E5["complete only the latch, process life/death belongs to the app itself"]
    end
    Create --> RecycleP
    Create --> RecycleO
    RecycleP --> Exit
    RecycleO --> Exit
```

Explicit requests (`engine.requestWorker(kind)`) are used for
process-level scenarios such as Job bootstrap. The supervisor periodically reconciles desired vs actual with `WorkerBackendOps.list()` (desired vs actual, 30s period by default, configurable), and the K8s implementation is eventually consistent.

Combination validation (fail-fast at startup if unsatisfied):

| Combination | Conclusion |
|---|---|
| `EAGER + maxSlots=-1` | Illegal: cannot pre-create infinitely many slots |
| `EAGER + defaultWorkerKind=ONESHOT` | Illegal: oneshot slots exit as soon as they are used up, and a pre-pulled pool quickly exhausts with nobody replenishing it; one-shot processes should use an explicit `LAZY + ONESHOT + JOB_BOOTSTRAP` request |
| `LAZY + PERMANENT + maxSlots=-1` | Legal but warning: slots only increase and never decrease, peak determines the resident scale |
| `LAZY + ONESHOT + maxSlots=-1` | Typical elastic temporary pool |

Scaling policy: the supervisor itself is **bidirectionally additive/subtractive** (the desired count can increase or decrease, with periodic reconciliation); whether the actual count can decrease is decided by backend capability — the in-library K8s backend can recycle both kinds (deleting a Job is precise to a single worker, see §4.7); only in the externally managed Deployment form is PERMANENT not scaled down by the library. `Local` (closing threads) can likewise be recycled. Drain guarantees must be configured when the elastic policy is enabled.

Algorithm and management scope of the desired state: the desired count is continuously computed from queue backlog (ready/inFlight/delayed together with caps and target water levels), not from external messages — decreases are triggered by backlog persistently falling (with hysteresis/cooldown to prevent oscillation) or by explicit events (pause/retire/stop clears the desired state to zero). The management scope is **all actual workers of this queue** (however many are seen via `list()` counts, including those pulled by other replicas), not only those spawned by itself; in execution, normally only objects it decides to stop itself are stopped.

While retiring (after `retire()`): the supervisor no longer spawns to replenish, slots exit naturally after finishing in-flight work, until all have exited.

Crash recovery: when a worker thread exits abnormally, the supervisor first reclaims the count (and reconciles with `WorkerBackendOps.list()`);
`EAGER/PERMANENT` replenishes immediately, and `LAZY` replenishes at the next demand signal.
Node-count scaling is decided by the `WorkerBackendOps` implementation (local threads / K8s replicas or Jobs / external platform); the supervisor manages only the desired state and reconciliation.

### 5.3 Lifecycle

- `start()`: verify the registry fingerprint, start the supervisor (deciding whether to pre-pull slots according to `spawnMode`), scheduler/renewer.
- `pause()` / `resume()`: workers no longer claim; the queue is unaffected (reversible, the engine is still alive).
- `retire()`: **irreversible retirement** — after setting the retirement state, the supervisor no longer spawns and workers no longer claim new tasks; in-flight tasks drain and the slots exit; the quiescence judgment condition is `retiring && active slots==0 && in-flight deliveries==0` (missing any one does not count, and a normal slot exit does not trigger it), and when the condition is satisfied the latch is completed, for the waiting party (app entry/starter runner) to call `close()` and finish up. This is equivalent to temporarily downgrading resident workers to oneshot behavior, and is the standard exit method for old-version workers during rolling upgrades. Difference from `pause()`: pause is recoverable and does not exit, retire is irreversible and ends with exit.
- `drain(timeout)`: stop intake, wait for queued + in-flight + delayed to return to zero; returns the counts.
- `stop()` / `close()`: graceful shutdown; interrupt after exceeding `shutdownGrace`.
- Forced shutdown (`EngineConfig.abortOnClose`): interrupt workers; unacked messages are reclaimed by leases.

`DrainResult` reports `queued / inFlight / delayed / openForks` (the three items are reported separately, not merged into a single count).

**EngineManager (multi-engine orchestration layer)**: the binding object conventionally used by `main` is not a single engine but an `EngineManager` explicitly constructed by the app
(a non-global singleton) — it aggregates all engines/supervisors in this process, with four responsibilities: `startAll()` lifecycle orchestration,
quiescence aggregation of all engines (when the `exitWhenQuiesced` configuration is on, uniformly close and hand over exit), whole-ecosystem state aggregation (each engine's
broker/ledger/worker counts summarized into one state view for monitoring endpoints and metrics), and shared resource holding (the same Redis/K8s client connection pool is injected by it into each engine,
released last on close). Producer and worker are the same code, assembled differently by configuration: the app only constructs the manager and registers engines (or the manager builds them by configuration) and is not forced into any `main` writing style.
**Spring assembly (the v2.0 official path)**: `EngineManager` is auto-configured by the starter as a container singleton in `@Bean` form (the assembly class is in the starter module, core has no framework annotations, and the domain classes themselves carry no Spring annotations); ordinary users **do not need to write the engine itself**, only handler beans and `TaskType` beans, declaring engines (queue/role/concurrency/backend) in configuration — the starter's auto-configuration builds each `TaskEngine` bean via the manager according to configuration, injecting shared clients, and distributes handler type sets to the corresponding engine's registry by configuration ownership. Users needing exotic assembly can also declare their own `@Bean TaskEngine` directly (built manually via a backend factory such as `LocalTaskEngines`, bound to a backend), and the manager adopts an existing bean when it detects one rather than rebuilding it. There are two ways to obtain an engine: inject the manager and call `manager.engine(name)`, or inject the corresponding `TaskEngine` bean directly by qualifier.

### 5.4 Startup validation

Its purpose is to **handshake-align the task contract versions of the producer and worker sides**: on the same queue, the
typeId/codec contract known to the delivering party must be completely consistent with what the consuming party knows, otherwise it will erupt at runtime in the form of an unknown typeId/corrupt payload
(poison dead letter). Note that what it aligns is the contract (type set+codec+schema), not the application code version —
if handler internal logic changes but the contract does not, the fingerprint is unchanged and a direct rolling release is allowed.

- The registry fingerprint consists of two parts: the **schema version** (the iteration number of the payload contract, a single queue-level value, +1 on incompatible contract changes; i.e. the task version mentioned earlier, and a codec-side rename is also acceptable) and the **registry version** (the worker registry version: the sorted typeId set + codec content type), consistent with the values in `q:{queue}:meta`. Note that the worker version here is the registry snapshot version, not the worker application's release version number — pure logic changes do not bump it.
- **The meta writer is the primary producer (decided)**: for each queue a class of fingerprint writer is designated (`EngineConfig.fingerprintWriter=true`, deployed at the primary-producer layer; multiple replicas of the same version write the same fingerprint, naturally idempotent). At first startup its fingerprint `HSETNX` establishes the meta; the upgrade procedure is that **the primary producer publishes first** — when a new-version primary producer starts and finds the meta inconsistent with its own fingerprint and it is the writer, it explicitly overwrites the meta and records an alert (this is the only allowed change path). When the primary producer has multiple replicas, writers do not elect a leader: same-version replicas writing the same fingerprint are naturally idempotent; overwriting must carry a monotonicity guardrail — overwriting is allowed only when its own schema version is greater than the version recorded in meta, preventing an old replica restarting during a rolling release from writing the new fingerprint back. A non-writer node that is inconsistent fails fast unconditionally.
- Inconsistency (non-writer): fail-fast, with a hint that "during a rolling upgrade the primary producer updates meta first, and workers are replaced after exiting via retire".
- Nodes of the same consumer group must use the same fingerprint.

## 6. Configuration

```java
public record EngineConfig(
        String queue,
        String keyPrefix,                 // default "iw2:"
        Role role,
        WorkerKind defaultWorkerKind, // kind used at automatic creation; explicit requests may override
        SpawnMode spawnMode,              // EAGER | LAZY, supervisor policy
        int maxSlots,                     // upper limit on simultaneously alive Workers; -1 = unlimited
        Duration claimTimeout,
        Duration visibilityTimeout,
        Duration shutdownGrace,
        Duration defaultForkRetention,
        Duration joinPollInterval,
        int maxPayloadBytes,
        long maxResultBytes,
        RetryPolicy defaultRetry,
        String consumerGroup,
        boolean schedulerEnabled,
        boolean fingerprintWriter   // primary producer=true, the sole writer allowed to write the meta fingerprint for this queue
) {}
```

All configuration is immutable (record + builder) and cannot be changed after construction.
The builder's `concurrency(n)` is retained as an alias for `maxSlots`; `maxSlots(-1)` means unlimited,
and is still subject to the combination validation in §5.2.

## 7. Guarantees and non-guarantees

**Guarantees**

- A fork settles only after all obligations have terminated (cancellation is the exception: cancellation is an immediate terminal state).
- join is idempotent; already-succeeded results of the same fork do not change.
- A task's success/failure/cancellation records a terminal state at most once (attempt fencing).
- At-least-once execution; a message is not acked when there is "neither a terminal-state record nor a persistent copy".
- Local and distributed adapters pass the same contract tests.

**Non-guarantees**

- exactly-once;
- cross-task execution order (not guaranteed within the same fork either; ordering results by sequence is merely display order);
- cancellation stopping code that does not respond to interruption;
- clock synchronization;
- forks never expiring (after retention expiry, join returns `EXPIRED`).
