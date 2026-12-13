# 08 - Atomicity boundaries, invariants, and notes

> This document collects all operations that "must hold together" as the implementation contract for core and the adapters.
> Design principle: **state follows the ledger, the message stream follows the broker; every write operation spanning both either completes within one
> atomic unit, or is covered by an explicit compensation/replay path.**

## 1. Operations requiring atomicity

"Atomic" means: intermediate states are invisible, and a crash does not leave a "half" result behind.

| # | Operation | Must hold together | Local implementation (`LocalTaskBackendOps`) | Redis implementation (`RedisTaskBackendOps`) |
|---|---|---|---|---|
| A1 | `fork.submit` | Check OPEN, maxTasks; `submitted++`, `pending++`, allocate sequence; message enqueued | One fork lock + enqueue | Single Lua (fork hash + XADD) |
| A2 | `seal` and concurrent submit | At most one of the two succeeds; after seal, pending==0 immediately yields DONE | Judged inside the `apply` lock | Single Lua |
| A3 | `onStart` | Check terminal state/cancelled/attempt; set `RUNNING(attempt, owner)` | Inside the `apply` lock | Single Lua |
| A4 | `onSucceed` | Task terminal state, result appended, `succeeded++`, `pending--`, possibly set DONE, emit event | Inside the `apply` lock | Single Lua |
| A5 | `onRetry` | Validate attempt; record error, `attempt+1`; **pending unchanged** | Inside the `apply` lock | Single Lua |
| A6 | `onFail` | Validate attempt; set FAILED, `pending--`, possibly set DONE | Inside the `apply` lock | Single Lua |
| A7 | Single-task cancel | `cancelRequested` flag; tasks not yet started get `pending--` and a terminal state | Inside the `apply` lock | Single Lua |
| A8 | `fork.cancel` | Fork set CANCELLED, recursively flag children, emit broadcast | Recursive inside the `apply` lock | Single Lua, all keys in the same slot |
| A9 | `link` | Parent `pending++`, `links++`, children set, child `parent` field | Parent+child locks (fixed order) | Single Lua |
| A10 | Child fork settle | Child terminal state + parent `pending--` + possibly parent DONE + propagate level by level | Recursive inside the `apply` lock | Single Lua, depth-limited |
| A11 | Delayed-retry write | Delayed copy (dueAt + payload) persisted before acking the original message | `apply` writes the delayed queue | Single Lua (ZADD + HSET) |
| A12 | Delayed-retry promotion | Take from ZSET/HASH → back to stream, promoted exactly once | `DelayQueue` single consumer | Single Lua |
| A13 | Dead letter | `onFail` + write DLQ + ack | Written to DLQ inside the same `apply` lock | Single Lua (terminal state + DLQ) |
| A14 | reclaim | Ownership transfer + re-judged by `onStart`; exceeding maxDeliveries goes to dead letter *(knob not yet read on the claim path; wire or remove — pending)* | reaper | `XAUTOCLAIM` + `apply` |
| A15 | join | **Subscribe before reading the snapshot**; events or polling afterward | `settled` future | SUBSCRIBE + snapshot + poll |
| A16 | Result retention cleanup | Cleanup and join reads must not interleave into "read a half-expired result" | TTL cleaner lock | TTL/script, join reads a snapshot |
| A17 | Lifecycle hooks | Executed after the ledger terminal state is written, before ack; exceptions isolated, terminal state unchanged | Called outside the lock | Called outside the script |
| A18 | `apply(plan)` concurrency | Plans for the same fork are serialized; a structural version mismatch must fail as a whole, completion-class operations skip version comparison and rely on attempt+atomic increments | Fork lock + version (structural class) | Lua validates the HASH version per guard |

Supplementary:

- A1 is the **submit invariant**: fork pending has already been incremented before or at the same time as the message becomes visible in the broker.
  "Message visible first, pending incremented later" is not allowed, otherwise join may settle early. The implementation is
  `StandardForkLedger.onSubmit` generating a `TransitionPlan` containing `Enqueue`, written once atomically by
  `TaskBackendOps.apply`.
- A4 is the **completion invariant**: the result and the counts are in the same atomic unit, otherwise "result present but pending not decremented"
  or vice versa occurs. The implementation is `StandardForkLedger.onSucceed` generating a plan, written once by `apply`.
- The A6/A13 failure paths must likewise write the terminal state and DLQ before ack; `apply` puts `WriteDeadLetter`
  and `UpdateFork` in the same plan, eliminating the "terminal state written, DLQ missing" window.
- The A17 hooks do not change the terminal state; critical "completion notifications" must use the outbox written atomically with the terminal state, not rely on hooks alone.
- The lock order for A9/A10 must be fixed (parent before child, or sorted by ForkId) to avoid deadlock.
- **A18 is the overall boundary**: `apply(plan)` is the sole cross-object write entry point; `snapshot` is read-only
  and has no side effects. A version conflict is not an error; core re-reads and recomputes.

## 2. Global invariants

Implementation and the TCK verify against these assertions:

| # | Invariant |
|---|---|
| I1 | Each obligation (task or link) is counted exactly once in the parent fork's `pending` |
| I2 | **Before ack, the task terminal state or the next persisted copy must already exist** |
| I3 | Each task/attempt records a terminal state at most once (attempt fencing) |
| I4 | Each successful task appends at most one result; `sequence` is monotonic and sortable |
| I5 | A fork settles only when `SEALED` and `pending==0`; cancel is the only exception (immediate terminal state) |
| I6 | There is no window where "the message is visible but pending has not been incremented" |
| I7 | Join is idempotent; successful results within retention are immutable; multiple waiters get consistent results |
| I8 | All keys participating in the same Lua are in the same slot (Redis Cluster hash tag) |
| I9 | `PROCEED` from `onStart` is the sole entry point for executing a handler; all other returns ack directly |
| I10 | Result decoding uses only types declared in the registry; no arbitrary polymorphic deserialization |

## 3. Non-atomic windows and fallbacks

These windows are accepted by design, but their consequences must be understood:

| Window | Consequence | Fallback |
|---|---|---|
| submit's `apply` committed, client received no reply | Caller retry may **submit twice** | Caller uses a deterministic TaskId/idempotency key; or accepts duplication (at-least-once) |
| `onSucceed`'s plan applied, ack lost | Message redelivered | `onStart` sees the terminal state → ack directly |
| Delayed copy written, crash before ack | Delayed message executes one extra time | Attempt fencing; the result is recorded only once |
| `apply(plan)` version conflict | This plan fails as a whole, no partial writes | `StandardForkLedger` re-snapshots, recomputes, and retries a bounded number of times |
| Cancel and success concurrent | Either may happen | Terminal-state first-writer-wins; a late success is ignored |
| Worker GCs for a long time | Lease reclaimed by another worker | Fencing discards the old result |
| pub/sub drops an event | Join may wake late | `joinPollInterval` polling fallback |
| Retention expires | Join returns `EXPIRED` | Set sufficient retention in advance, or narrow the fork granularity |
| Cross-queue / cross-engine operations | No atomicity | Use an orchestration task or a chain ledger; do not pretend there is a cross-queue transaction inside core |
| Local JVM crash | Queue, fork, and results all lost | Local adapter is positioned for single-process/testing; production uses distributed |
| Redis AOF `everysec` failure | May lose roughly the last 1 second of writes | Use `appendfsync always` when commits must be durable, and accept the performance cost |
| Node clock skew | Slight deviation in delay timing | Critical ordering does not depend on the clock; dueAt affects only "how late", not "whether it executes exactly once" |
| Handler side effects | At-least-once executes repeatedly | Handler must be idempotent; use `ctx.taskId()+ctx.attempt()` as the idempotency key |

## 4. Per-adapter implementation requirements

### 4.1 Local (`LocalTaskBackendOps` + `Standard*`)

- Every state transition in `StandardForkLedger` generates a `TransitionPlan`; `LocalTaskBackendOps.apply`
  completes all mutations inside the corresponding `ForkRecord.lock` and increments version. Only in-memory operations inside the lock;
  **do not execute a handler or a blocking callback inside the lock**.
- The `settled` future completes outside the lock, avoiding deadlock from a callback acquiring the lock in reverse.
- `LocalTaskBackendOps.claim` must put "taking from ready" and "registering in-flight/lease" in the same critical section;
  otherwise an invisible state appears between the reaper and claim.
- When `fork.cancel` recursively cancels child forks, lock in a fixed order (or collect IDs first, then lock one by one).
- There is no persistence locally: a process crash loses data — that is a positioning difference, not a bug.
- There is only one set of `StandardTaskBroker`/`StandardForkLedger`/`StandardDelayScheduler`/
  `StandardSignalBus`; there are no local-specific implementations of the four.

### 4.2 Redis (`RedisTaskBackendOps` + `Standard*`)

- All multi-key scripts must be in the same slot; queue keys, fork keys, results, and delayed use the same hash tag.
- `apply(plan)` is a single Lua: when `guard=REQUIRED`, first validate `fork.version` (SKIP skips it, see `docs/13` §5), then execute all mutations and increment version;
  on conflict it returns `CONFLICT` and `StandardForkLedger` recomputes.
- A script only does state checks and writes, not network/large-object operations; result bytes are encoded before entering the script.
- `XAUTOCLAIM` and `onStart` are not atomic: a claimed message still goes through `onStart` fencing.
- `XACK` goes after `apply` (terminal state/delayed copy); `XDEL` is optional and cannot substitute for PEL cleanup.
- `XTRIM`/`MAXLEN` must not be executed blindly while there is still pending.
- Primary-replica failover + `everysec` has a lost-write window; scenarios where "submission must be durable" need explicit configuration.
- There is only `RedisTaskBackendOps`; do not copy a broker/ledger state machine for Redis.

### 4.3 JDBC (`JdbcTaskBackendOps` + `Standard*`)

- `apply(plan)` completes within one database transaction: `UPDATE iw_fork ... WHERE version=?`,
  affected rows = 0 → `ConflictException`; after all mutations succeed, `version++`.
- `claim` uses `FOR UPDATE SKIP LOCKED`, and lease time uses the database `now()`.
- Completion/retry/failure/dead-letter/link all fold into `apply`; do not split them into two transactions.
- No transaction is held while the handler executes; claim and apply are both short transactions.
- `SignalBus` defaults to no-op + polling; correctness must not depend on database notifications.

## 5. Gaps still to be confirmed in the design

These questions have no final answer in the current documents and must be decided before implementation:

> Unified tracking see .

1. **Submit idempotency key**: `Fork.submit` currently has no idempotency key. A client timeout retry will submit twice.
   It is suggested to add `idempotencyKey` to `TaskOptions` (or allow the caller to specify a deterministic `TaskId`),
   with the backend deduplicating by key; the local backend likewise deduplicates by key.
2. **Late success after cancel**: the rule should be explicit — "terminal-state first-writer-wins; a late success writes no result,
   increments no count, and acks directly"; `JoinResult` contains only results that succeeded before the cancel.
3. **Failure path for oversized results**: `maxResultBytes` excess should be judged before `onSucceed`,
   turning into fatal/DLQ, rather than "task succeeded but the result cannot be saved".
4. **Attach to a terminal fork**: the behavior of `engine.attach(forkId)` for `DONE/CANCELLED/EXPIRED`
   needs definition (suggested: read-only snapshot or throw `ForkClosedException`).
5. **AOF configuration**: the `everysec` lost-write window is already written in the operations notes of `03`/`11`; at implementation time it still needs deciding
   whether to provide an `appendfsync always` configuration profile and performance alerts.
6. **`PER_TASK` result references**: whether the tasks hash stores only result references or inline results needs deciding together with
   `maxResultBytes` and retention.

Resolved:

- **DLQ atomicity**: `WriteDeadLetter` is already folded into `onFail`'s `TransitionPlan`,
  completing together with the terminal state/counts in the same `apply` (A13).
- **Local claim critical section**: already written in `02` §3.1 and A18 of this document.
- **Cross-SPI submit/complete atomicity**: uniformly borne by `TaskBackendOps.snapshot/apply`.

## 6. Verification checklist (must-test in the TCK)

- [ ] Submit and seal concurrent: at most one submit succeeds; an empty fork settles to DONE immediately after seal
- [ ] Join immediately after submit: does not return early due to "pending not yet added, message already visible"
- [ ] Crash after onSucceed, before ack: redelivery does not double-account
- [ ] Crash after the delayed copy is written: at most one extra execution, no lost task
- [ ] Fault injection for onFail and DLQ (see §1 A13)
- [ ] Cancel vs. success race: terminal state recorded only once
- [ ] Link and parent settle concurrent: the parent does not reach DONE before the link completes
- [ ] Reclaim and a late result from an old worker: fencing discards it
- [ ] Join and retention expiry: returns EXPIRED, throws no undefined exception
- [ ] Multiple waiters on the same fork: consistent results, wakes without lost events
- [ ] Cross-queue limitation: no cross-queue atomicity promise
