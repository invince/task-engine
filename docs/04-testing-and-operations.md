# 04 - Testing, observability, and operations

## 1. Testing strategy

**Process decision (user): do not adopt TDD; the first version closes out in the order "implementation + unit tests → demo verification → Testcontainers → conformance"**: the design documents are already specific enough, so implement completely first with unit tests; use the design contracts (the `08` acceptance checklist) as the source of truth for tests and backfill tests afterward. Then run a few demo scenarios to verify, then do Testcontainers real-container integration tests, and after everything is green add conformance (TCK) as the release gate. The standalone demo module still goes in the next version; only its demo verification step is performed within this version's sequence.

Four layers, becoming slower further down:

| Layer | Scope | Tool | Goal |
|---|---|---|---|
| L1 Unit | core state machine, retry policy, serialization | JUnit 5 | Pure logic, no IO |
| L2 Contract (TCK) | local and redis run the same test cases | `task-engine-conformance` | Semantic consistency |
| L3 Integration/chaos | real Redis, crashes, network | Testcontainers + Toxiproxy | At-least-once, no lost fork |
| L4 Performance | throughput, join latency, Redis round trips | JMH | Regression baseline |

### 1.1 Contract tests (TCK)

`task-engine-conformance` provides the abstract base class `AbstractEngineConformanceTest`; backends only need to create a `TaskEngine`. Both local and redis must pass. **Landed**: 26 abstract scenarios run on both backends (the list below minus the deferred/blocked items), plus backend-specific cases (Redis: two-node fencing, poison payload, retention expiry, CLIENT-PAUSE partition, promotion exactly-once; local: oversized payload/result, 20k-fork), chaos cases (mid-task abort redelivery, AOF restart, online Redis restart, outbox redelivery faults) and dual-backend chain/outbox tests. Coverage status lives in `conformance/conformance-tests.md`.

Must cover:

- **Submit/join**: empty fork, single task, batch, multiple waiters, repeated join, join again after timeout.
- **Seal race**: seal concurrently with submit, at most one succeeds; after seal, pending reaching zero immediately yields DONE.
- **Results**: `NONE / AGGREGATE / PER_TASK`; results sorted by sequence; deterministic gather.
- **Failure**: retryable, non-retryable, exceeding maxAttempts, dead letter, `WAIT_ALL` and `FAIL_FAST`.
- **Retry**: backoff, jitter range, pending does not decrease, no "fake idle" during the delay.
- **Cancel**: in queue, running, whole fork, child fork propagation, cancel vs. success race.
- **Linkage**: parent-child fork, parent join waits for child, child failure policy, recursive cancel.
- **Lifecycle**: pause/resume, drain (including delayed retries and open forks), graceful/forced stop.
- **Fencing**: simulate a late result from an old attempt; it must be ignored.
- **Poison**: unknown typeId, bad payload, oversized payload/result → dead letter and does not block the queue.
- **Registry**: startup fails when fingerprints are inconsistent.
- **TTL**: after retention expires, join returns EXPIRED; results are not deleted early.

### 1.2 Fault injection

The local adapter provides test-only hooks:

```java
LocalFaults.crashAfterExecute();
LocalFaults.dropNextAck();
LocalFaults.pauseRenewal();
LocalFaults.failLedgerWriteOnce();
```

The redis adapter uses containers/Toxiproxy:

- kill consumer process/thread;
- Redis restart (AOF);
- network partition, timeout;
- primary-replica failover;
- clock skew (affects only the deadline, not ledger order).

Each fault corresponds to an assertion: no lost fork, no double accounting, eventual settle, consistent results.

### 1.3 Performance baseline

- How small-task throughput (tasks/s) changes with concurrency;
- join wake-up latency (pub/sub vs poll);
- number of Redis round trips per task (target: claim 1 + start 1 + finish 1 + ack 1, pipelineable);
- impact of payload size on throughput;
- impact of fork scale (1k / 10k / 100k) on memory and join time.

Measured baseline (2026-12-13, GB10 host, `EngineBenchmark` in the conformance module): see `13` §9.

## 2. Observability

### 2.1 Events

Each engine exposes an event stream (no static singleton):

```java
public interface EventStream extends AutoCloseable {
    void subscribe(Consumer<EngineEvent> listener);
}
```

Event types:

```
TASK_SUBMITTED, TASK_STARTED, TASK_SUCCEEDED, TASK_RETRY_SCHEDULED,
TASK_FAILED, TASK_CANCELLED, TASK_DEAD_LETTERED,
FORK_CREATED, FORK_SEALED, FORK_SETTLED, FORK_CANCELLED, FORK_EXPIRED,
WORKER_STARTED, WORKER_STOPPED, JOIN_WAITED, JOIN_TIMED_OUT
```

Events carry only id, type, attempt, time, and error code — not payload/result (which may be large and contain sensitive data).

### 2.2 Metrics

Suggested naming (the Micrometer adapter is provided in the starter):

```
worker.tasks.submitted          counter   {queue,type,role}
worker.tasks.completed          counter   {queue,type,outcome}
worker.tasks.retried            counter   {queue,type}
worker.tasks.dead_lettered      counter   {queue,type,reason}
worker.tasks.in_flight          gauge     {queue}
worker.queue.depth              gauge     {queue}
worker.queue.oldest_age_seconds gauge     {queue}
worker.delayed.depth            gauge     {queue}
worker.dlq.depth                gauge     {queue}
worker.fork.open                gauge     {queue}
worker.fork.pending             gauge     {queue}
worker.join.latency             timer     {queue,outcome}
worker.join.timeouts            counter   {queue}
worker.lease.renew_failures     counter   {queue}
worker.lease.reclaimed          counter   {queue}
```

> **Implementation status**: gauges (`worker.queue.depth`, `worker.tasks.in_flight`, `worker.delayed.depth`, `worker.dlq.depth`, `worker.workers.active`) and counters `submitted/completed/retried/dead_lettered` are implemented in the starter (`TaskEngineMeterBinder` + `MetricsLifecycle`, tags per docs/04 table). Join-latency and lease counters await core event hooks. Health: `TaskEngineHealthIndicator` reports UP with per-engine broker details.

### 2.3 Logging and tracing

- Worker log MDC: `queue`, `taskId`, `forkId`, `type`, `attempt`.
- The envelope carries the W3C `traceparent` (set it via `TaskOptions.traceparent`, e.g. from your producer's current context); the worker creates the corresponding span. The OpenTelemetry adapter is provided in the starter (optional `opentelemetry-api` dependency): `OpenTelemetryLifecycle` starts one `task.execute` consumer span per attempt, parented from the envelope `traceparent`, when an `OpenTelemetry` bean is present.
- Do not print payload/result verbatim; when troubleshooting, print length, type, and hash instead.

> **Admin endpoint**: the `task-engine-admin` module registers a read-only Actuator endpoint (`taskengine`): `GET /actuator/taskengine` lists engine views, `/actuator/taskengine/engine/{name}` one engine, `/actuator/taskengine/deadLetters/{name}?limit=` dead letters, `/actuator/taskengine/fork/{name}/{forkId}` fork snapshot + results. By default no mutating operations exist there; with `taskengine.admin.mutations-enabled=true` a separate opt-in endpoint `taskengineMutations` exposes DLQ replay/discard (audited on the `taskengine.admin.audit` logger, no user identity of its own) — exposure follows standard actuator management configuration (`management.endpoints.web.exposure.include=taskengine`, web app required).

## 3. Operations runbook essentials

### 3.1 Deployment shapes

| Shape | Description |
|---|---|
| Monolith | Each application node is `FULL`, both producer and worker |
| Separate frontend/backend | Frontend `PRODUCER` (concurrency=0), worker nodes `WORKER` |
| Dedicated queues | Small tasks / heavy tasks each get their own engine (queue), with different concurrency |
| Mixed small/large tasks (routing) | `RoutedEngine` dispatches by rule: small tasks → resident engine (`EAGER+PERMANENT`), large tasks → oneshot engine (`LAZY+ONESHOT`, external scaler spawns the Job) |
| Resident queue | `EAGER + PERMANENT` long-running Deployment (short queue) |
| Large-task queue | `LAZY + ONESHOT` Job: external scaler spawns a single-task Pod per backlog item (long queue) |
| Pipeline | Use a linked child fork within the same engine; use a parent task for synchronous cross-engine orchestration; use the optional pipeline module for automatic continuation (`docs/12`, same-storage mode) |

### 3.2 Scaling

- Metrics: stream lag, queue depth, oldest age, in-flight.
- Node scaling: add worker nodes (same consumer group); in-process slots are controlled by WorkerSupervisor's spawnMode/maxSlots (see `01` §5.2).
- Scale-in: `pause` → `drain(timeout)` → exit; unfinished messages are reclaimed via lease.
- By default, do not use the "one K8s Job per task" shape; if a large-task queue needs that shape, use `K8sWorkerBackendOps` from the optional `task-engine-k8s` module (the interface is in core; the implementation is not a core dependency).

### 3.3 Common faults

| Symptom | Troubleshooting |
|---|---|
| Fork never settles | Whether pending still has an unfinished link; whether a child fork is stuck; whether the delayed queue has tasks |
| Join times out but the task already completed | Whether the result is oversized; whether retention is too short; poll/pubsub connection |
| Mass reclaim | Handler too slow or blocking; whether the renewal thread is alive; whether visibility is too short |
| Duplicate execution | Normal at-least-once; check handler idempotency; check delivery count |
| DLQ growth | Unknown typeId, deserialization failure, poison message, persistent business failure |
| Redis memory growth | Fork not expired, oversized results, uncleaned stream, PEL backlog |

### 3.4 Dead-letter handling

- `DeadLetterSource` provides peek-style list/detail/per-error-code statistics;
- Replay and discard are **implemented at the `TaskEngine` facade** (`2a8e78d`): replay creates a **new task in a new fork** (attempt reset to zero, deadline recomputed over the original window, idempotency key `dlq-replay:<taskId>`), discard records the reason for audit;
- The admin Actuator endpoint stays **read-only by design** (mutations over HTTP need an auth/audit decision, tracked separately).
- A dead letter contains the original envelope, attempts, error code/class name/message, and time.

### 3.5 Security

- No Java deserialization; the codec only accepts registered types.
- Redis TLS + ACL, no public-network access.
- Each engine has an independent key prefix; arbitrary clients are not allowed to write to the stream in production.
- Hard caps on payload/result size, fork maxTasks, and retention.
- A handler is code and can only be provided by a trusted deployment; never treat user input as a typeId.

**Admin endpoint security**: the read-only `taskengine` endpoint and the opt-in `taskengineMutations`
endpoint (DLQ replay/discard, `taskengine.admin.mutations-enabled=true`) have no identity of their own.
Do not expose them publicly: protect `/actuator/taskengine*` with Spring Security (HTTP Basic/roles) or an
authenticating gateway, e.g. a `SecurityFilterChain` requiring an `ADMIN` role on
`EndpointRequest.to("taskengine", "taskengineMutations")` plus `management.endpoints.web.exposure.include`.
Every mutation writes an audit line on `taskengine.admin.audit` with action, engine, task id,
(for discard) reason, and a best-effort `user=` (Spring Security principal if present, else an MDC
`user` key, else `anonymous`) - so the audit trail is attributable once the endpoint is behind auth.

## 4. Code-comment conventions (implementation-period requirements)

The following scenarios must state the reason in code comments (not just "what", but "why this scenario"):

- **The three SKIP branches in the Worker (loop body)**: after claim, `onStart` judging `SKIP_TERMINAL` (redelivery after a lost ack; already terminal, do not execute again), `SKIP_CANCELLED` (already cancelled while queued), `SKIP_STALE` (duplicate delivery of an old attempt) — each commented with the triggering scenario and why `discard` is called;
- **`complete` call sites**: comment the ordering invariant (I2) "ledger terminal state / delayed copy lands first, hook in the middle, ack last" to prevent later readers from swapping the order;
- **ForkLedger/Lua key validation points**: attempt/terminal-state validation, the seal vs. submit mutual-exclusion check, settle when pending reaches zero — comment the corresponding `08` atomicity numbers (A1/A4/A13, etc.);
- **Retry path**: at `onRetry`, comment the reasons for "land the delayed copy before ack" and "retry does not decrement pending";
- **Lock critical sections**: comment the lock scope (single fork, only covers field updates) and the convention for callbacks outside the lock (conclusions encoded in code).

Background: reviews of these scenarios took multiple rounds of verbal derivation; if not written into comments, future readers of the code will inevitably ask again.
