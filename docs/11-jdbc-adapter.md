# 11 - JDBC adapter design (draft, not delivered in v2.0, next version)

> Prerequisite: `core`, `local`, and `redis` already exist. The database version does not reimplement fork/join,
> it implements the single backend SPI: `JdbcTaskBackendOps`. **Use the database to carry both "communication" and "storage"**.
>
> Advantages of the database version: the broker and the ledger are in the same database, and `apply(plan)` can use
> **one local transaction** to complete, without the Redis Lua constraint of "same slot + script".
> Cost: throughput and latency are worse than Redis, and the fork-count row may become a hotspot.

## 1. SPI to implement

Implement only one:

```java
final class JdbcTaskBackendOps implements TaskBackendOps {
    // claim / renew / ack / nack
    // snapshot / apply / results
    // schedule / watch / publish
}
```

The four semantic interfaces are provided by core:

```
StandardEngineBackend.of(new JdbcTaskBackendOps(dataSource))
  ├── StandardTaskBroker
  ├── StandardForkLedger
  ├── StandardDelayScheduler
  └── StandardSignalBus
```

There is no `JdbcTaskBroker` / `JdbcForkLedger`. The database version does not need to split into four classes by interface,
nor does it need to implement fork/join decisions in the backend; `StandardForkLedger` is responsible for the state machine,
and `JdbcTaskBackendOps` is responsible only for atomic persistence.

## 2. Atomic boundary: apply(plan)

`StandardForkLedger` reads a `snapshot`, uses `LedgerPolicy` to compute a `TransitionPlan`,
and then calls `JdbcTaskBackendOps.apply(plan)`. The database version must guarantee:

- for `guard=REQUIRED` (structural class), `expectedVersion` matches `iw_fork.version`, otherwise `ConflictException` is thrown; `guard=SKIP` (completion class) skips the comparison and relies on the task-row attempt condition + count increments for the guarantee (see `docs/13` §5);
- the entire plan completes within one transaction;
- on success, `version++` and `ApplyResult` is returned;
- on failure, everything is rolled back, and core re-snapshots/recomputes/retries (only REQUIRED-class plans go through conflict retry).

```java
ApplyResult apply(TransitionPlan plan) {
    return txTemplate.execute(status -> {
        // CreateFork must be inserted first; the first plan's expectedVersion = 0.
        for (Mutation m : plan.mutations()) {
            switch (m) {
                case CreateFork c    -> insertFork(c.spec());
                case Enqueue e       -> insertTask(e.envelope());
                case SetTask s       -> updateTask(s);
                case AppendResult r  -> insertResult(r);
                case UpdateFork f    -> updateFork(f);
                case WriteDeadLetter d -> insertDlq(d);
                case LinkChild l     -> insertChild(l);
                case CancelSubtree c -> cancelSubtree(c);
            }
        }

        // Only compare version when guard=REQUIRED; SKIP (completion class) skips the comparison and only increments (see docs/13 §5)
        int updated = plan.guard() == VersionGuard.REQUIRED
            ? jdbc.update("UPDATE iw_fork SET version = version + 1 WHERE fork_id = ? AND version = ?",
                          plan.fork(), plan.expectedVersion())
            : jdbc.update("UPDATE iw_fork SET version = version + 1 WHERE fork_id = ?", plan.fork());
        if (updated == 0) throw new ConflictException();

        return new ApplyResult(plan.expectedVersion() + 1, plan.sequence());
    });
}
```

- Placing the version check at the end is also fine: the whole transaction rolls back when `ConflictException` is thrown, leaving no partial writes (only structural-class plans with `guard=REQUIRED` go through this check).
- A stricter implementation may `SELECT ... FOR UPDATE` and validate the version before executing mutations,
  but must stay in the same transaction. Both approaches satisfy the `apply` contract.
- `CreateFork` is inserted only when `version=0`; a unique-key conflict likewise rolls back.

Key points:

- `CreateFork`: on first submission, insert the `iw_fork` row; `snapshot` of an unknown fork returns `version=0`;
- `submit`: `pending++` and inserting the task row happen in the same transaction;
- `complete`: task terminal state + result + `pending--` + possible settle happen in the same transaction;
- `retry`: task `attempt/visible_at/error` happen in the same transaction (pending unchanged);
- `fail`: task terminal state + DLQ + `pending--` + possible settle happen in the same transaction;
- `link`: child + parent `pending++/links++` happen in the same transaction;
- `cancel`: fork terminal state + subtree marking happen in the same transaction.

> This is the most important thing in the database version. Without it, splitting into two transactions creates windows of "task inserted, pending not incremented"
> or "terminal state written, DLQ missing". This design thereby closes the cross-SPI atomic boundary problem.

## 3. Table structure

Minimal schema (field names may be adjusted by dialect):

```sql
CREATE TABLE iw_fork (
  fork_id       VARCHAR(64) PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  version       BIGINT NOT NULL DEFAULT 0,
  state         VARCHAR(16) NOT NULL,      -- OPEN/SEALED/DONE/CANCELLED
  submitted     BIGINT NOT NULL DEFAULT 0,
  pending       BIGINT NOT NULL DEFAULT 0,
  succeeded     BIGINT NOT NULL DEFAULT 0,
  failed        BIGINT NOT NULL DEFAULT 0,
  cancelled     BIGINT NOT NULL DEFAULT 0,
  links         BIGINT NOT NULL DEFAULT 0,
  next_sequence BIGINT NOT NULL DEFAULT 0,
  max_tasks     INT NOT NULL,
  result_mode   VARCHAR(16) NOT NULL,
  parent_id     VARCHAR(64),
  created_at    TIMESTAMP NOT NULL,
  settled_at    TIMESTAMP,
  expires_at    TIMESTAMP
);

CREATE TABLE iw_task (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  fork_id       VARCHAR(64) NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  type_id       VARCHAR(128) NOT NULL,
  payload       BLOB NOT NULL,
  state         VARCHAR(16) NOT NULL,      -- READY/RUNNING/SUCCEEDED/FAILED/CANCELLED/DEAD_LETTERED
  attempt       INT NOT NULL DEFAULT 0,
  visible_at    TIMESTAMP NOT NULL,
  locked_by     VARCHAR(128),
  locked_until  TIMESTAMP,
  delivery_count INT NOT NULL DEFAULT 0,
  error_code    VARCHAR(64),
  error_message VARCHAR(1024),
  created_at    TIMESTAMP NOT NULL,
  finished_at   TIMESTAMP,
  UNIQUE (fork_id, task_id)
);

CREATE TABLE iw_result (
  fork_id       VARCHAR(64) NOT NULL,
  seq           BIGINT NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  payload       BLOB NOT NULL,
  created_at    TIMESTAMP NOT NULL,
  PRIMARY KEY (fork_id, seq),
  UNIQUE (fork_id, task_id)
);

CREATE TABLE iw_fork_child (
  parent_id     VARCHAR(64) NOT NULL,
  child_id      VARCHAR(64) NOT NULL,
  PRIMARY KEY (parent_id, child_id)
);

CREATE TABLE iw_dlq (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  fork_id       VARCHAR(64) NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  type_id       VARCHAR(128) NOT NULL,
  payload       BLOB NOT NULL,
  attempt       INT NOT NULL,
  error_code    VARCHAR(64),
  error_message VARCHAR(1024),
  created_at    TIMESTAMP NOT NULL
);
```

Indexes:

```sql
CREATE INDEX ix_task_claim ON iw_task (queue, state, visible_at, id);
CREATE INDEX ix_task_lease ON iw_task (state, locked_until);
CREATE INDEX ix_task_fork  ON iw_task (fork_id, state);
CREATE INDEX ix_fork_expire ON iw_fork (expires_at);
```

> The broker and the ledger use the same `iw_task` table: `state` serves as both delivery state and task state,
> avoiding inconsistency between two copies of state. The payload is cleaned up together with the task row after completion and fork retention expire.

## 4. State mapping

| v2 concept | DB column |
|---|---|
| Task pending execution | `state=READY` and `visible_at <= now()` |
| In-flight / lease | `state=RUNNING` + `locked_by/locked_until` |
| Succeeded | `state=SUCCEEDED` |
| Retryable | `state=READY`, `attempt+1`, `visible_at=now()+backoff` |
| Non-retryable | `state=FAILED` |
| Dead letter | `state=DEAD_LETTERED` + `iw_dlq` row |
| Cancelled | `state=CANCELLED` |
| Fork settle | `iw_fork.state=DONE` and `pending=0` |

The `attempt` semantics match v2: incremented on each claim/reclaim, and `onSucceed/onFail` use
`WHERE attempt = ?` for fencing.

## 5. Claim

PostgreSQL (9.5+):

```sql
UPDATE iw_task
SET state = 'RUNNING',
    locked_by = :owner,
    locked_until = now() + (:visibilityTimeout * interval '1 second'),
    attempt = attempt + 1,
    delivery_count = delivery_count + 1
WHERE id = (
  SELECT id FROM iw_task
  WHERE queue = :queue
    AND state = 'READY'
    AND visible_at <= now()
  ORDER BY visible_at, id
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
RETURNING id, fork_id, task_id, type_id, payload, attempt;
```

- `SKIP LOCKED` lets multiple workers claim concurrently without blocking each other;
- `ORDER BY visible_at, id` is approximate FIFO, with no strict fairness guarantee;
- use **database time** `now()`, not dependent on node clocks;
- batch claim may use `LIMIT n`, but watch transaction hold time.

MySQL 8.0+ likewise supports `SKIP LOCKED`; SQL Server uses `READPAST`; Oracle uses
`SKIP LOCKED`.

## 6. Renew, reclaim, ack

**Renew**

```sql
UPDATE iw_task
SET locked_until = now() + (:visibilityTimeout * interval '1 second')
WHERE id = :id AND locked_by = :owner AND state = 'RUNNING';
```

**Reclaim** (any node executes periodically, `SKIP LOCKED` avoids duplicates):

```sql
UPDATE iw_task
SET state = CASE WHEN delivery_count >= :maxDeliveries
                 THEN 'DEAD_LETTERED' ELSE 'READY' END,
    locked_by = NULL,
    locked_until = NULL,
    visible_at = now()
WHERE id IN (
  SELECT id FROM iw_task
  WHERE state = 'RUNNING' AND locked_until < now()
  ORDER BY locked_until
  LIMIT :batch
  FOR UPDATE SKIP LOCKED
)
RETURNING id, fork_id, task_id, attempt, delivery_count, payload;
```

- When reclaim races with completion, the row lock decides the order; completion uses `attempt` fencing, and results from the old attempt are ignored;
- Rows exceeding `maxDeliveries` must also update fork `pending--` and write the DLQ (in the same transaction).

**ack**

- The DB version's `ack` may be a no-op (the completion/failure transaction has already put the row into a terminal state), or update `acked_at`;
- Do not use `DELETE` as ack: join/fencing need to retain task state until retention.

## 7. Complete, retry, fail

These are all generated as plans by `StandardForkLedger`, and `JdbcTaskBackendOps.apply` executes them in one transaction.

**Complete**:

```sql
BEGIN;
UPDATE iw_task
SET state='SUCCEEDED', finished_at=now(), error_code=NULL
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';

INSERT INTO iw_result(fork_id, seq, task_id, payload, created_at)
VALUES (:fork, :seq, :task, :result, now())
ON CONFLICT (fork_id, task_id) DO NOTHING;

UPDATE iw_fork
SET succeeded = succeeded + 1, pending = pending - 1
WHERE fork_id=:fork;

UPDATE iw_fork
SET state='DONE', settled_at=now()
WHERE fork_id=:fork AND state='SEALED' AND pending=0;

UPDATE iw_fork SET version = version + 1
WHERE fork_id=:fork AND version=:expectedVersion;
COMMIT;
```

- `UPDATE ... WHERE attempt=...` returning 0 rows means stale/duplicate; commit directly (idempotent);
- `INSERT ... ON CONFLICT` guarantees the same task writes only one result;
- fork settle and counts are in the same transaction, naturally atomic.

**Retry**:

```sql
UPDATE iw_task
SET state='READY', attempt=attempt+1,
    visible_at=now() + (:backoff * interval '1 second'),
    locked_by=NULL, locked_until=NULL,
    error_code=:code, error_message=:msg
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';
```

- No separate delay table is needed: `visible_at` is the delayed queue;
- No need for `scheduler.schedule` to write again; the retry plan already includes `visibleAt`.

**Fail / dead letter**:

```sql
UPDATE iw_task SET state='FAILED'|'DEAD_LETTERED', finished_at=now() ...
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';

INSERT INTO iw_dlq(...) VALUES (...);

UPDATE iw_fork SET failed=failed+1, pending=pending-1 WHERE fork_id=:fork;
UPDATE iw_fork SET state='DONE', settled_at=now()
WHERE fork_id=:fork AND state='SEALED' AND pending=0;
```

## 8. Cancel and link

**Cancel fork**:

- One transaction updates `iw_fork.state='CANCELLED'`;
- Recursively mark children (PostgreSQL can use a recursive CTE, other dialects use an application-layer loop, with a depth limit);
- Unstarted tasks, after claim, are checked by `onStart` for fork state and set to `CANCELLED`;
- Running tasks can only be handled best-effort: application-layer interruption, late results ignored by fencing.

**link**:

```sql
BEGIN;
INSERT INTO iw_fork_child(parent_id, child_id) VALUES (:parent, :child);
UPDATE iw_fork SET pending = pending + 1, links = links + 1
WHERE fork_id=:parent;
UPDATE iw_fork SET parent_id=:parent WHERE fork_id=:child;
COMMIT;
```

When a child fork settles, decrement the parent's `pending` in the same transaction, and continue propagating upward (with a depth limit).
Note lock ordering: sort by `fork_id` or parent before child, to avoid deadlocks.

## 9. join and signals

- `SignalBus` defaults to **no-op**, and `join` polls with `SELECT state,pending,... FROM iw_fork`;
  poll interval `joinPollInterval` (default 1-2s);
- PostgreSQL optionally `LISTEN/NOTIFY` for acceleration: `NOTIFY` on settle, waiters read a snapshot after receiving it;
  polling fallback is still retained (NOTIFY is not durable);
- join reads a snapshot first, then subscribes, then reads a snapshot again, to avoid lost wakeups;
- results are read from `iw_result` sorted by `seq`;
- after retention expires, join returns `EXPIRED`.

## 10. Idempotency, fencing, and consistency

| Invariant | DB guarantee |
|---|---|
| Submit: pending++ and task insertion are atomic | Same transaction |
| Complete: terminal state + result + counts are atomic | Same transaction |
| Each task/attempt records its terminal state only once | `WHERE attempt=? AND state='RUNNING'` + row lock |
| Results are not duplicated | `UNIQUE(fork_id, task_id)` |
| Terminal state exists before ack | Returned only after the completion transaction commits |
| attempt fencing | Conditional `attempt` update |
| Cancel vs. success race | Row lock + first-writer-wins |
| Concurrent plans | Structural-class `iw_fork.version` optimistic-lock conflicts are recomputed by core; completion-class skips version comparison (row lock + count increments + conditional attempt update) |

The recommended database isolation level is `READ COMMITTED`; do not use `SERIALIZABLE` by default,
otherwise retries must be handled. During handler execution, **do not hold a database transaction**: claim/apply should both be short transactions.

## 11. Cleanup, indexes, and partitioning

- Task rows are retained until fork retention expires: used for fencing, join, and auditing;
- `iw_result` and `iw_task` are periodically deleted or partition-dropped by `expires_at`;
- `iw_dlq` sets a retention period and alerts;
- Large tables are partitioned by `queue` or time; `ix_task_claim` is the critical index;
- `iw_fork.pending` is a hotspot row: large forks (100k+) will have row-lock contention. Mitigations:
  - split into chunk forks;
  - batch completion updates;
  - or split counts into multiple shard rows and aggregate at join time (trading complexity for throughput).

## 12. Performance and applicable scenarios

| Dimension | DB version | Redis version |
|---|---|---|
| Latency | Milliseconds to tens of milliseconds (affected by the DB) | Sub-millisecond to milliseconds |
| Throughput | Medium-low (affected by row locks/indexes/transactions) | High |
| Consistency | Strong (local transaction) | Depends on Lua + single slot |
| Operations | Reuses the existing DB; backup/auditing is convenient | Requires Redis HA/AOF |
| Large fork counts | Hotspot-row contention | A single key increment is also hot, but faster |
| Delayed retry | `visible_at`, simple | ZSET + Lua |
| join wakeup | Polling / LISTEN-NOTIFY | pub/sub + polling |

Suitable for: scenarios where throughput requirements are not high, a strong-consistency database already exists, and reuse of backup/auditing/transaction capabilities is desired.
Not suitable for: extremely high throughput, large numbers of short tasks, and oversized forks.

## 13. Dialects and testing

- PostgreSQL: `SKIP LOCKED`, `RETURNING`, `ON CONFLICT`, recursive CTE, `LISTEN/NOTIFY`;
- MySQL 8+: `SKIP LOCKED`, `ON DUPLICATE KEY`, no `RETURNING` (supplement with `SELECT`);
- SQL Server: `READPAST` + `OUTPUT`;
- Oracle: `SKIP LOCKED` + `RETURNING INTO`;
- Testing uses Testcontainers to run real databases, integrated into `task-engine-conformance`;
- Must test: concurrent claim, lease reclaim, completion vs. reclaim races, retry, dead letters, cancellation, link, retention,
  transaction rollback, connection-pool exhaustion, clock uses DB time, `apply` version conflicts.

## 14. Open decisions

- `TaskBackendOps.snapshot/apply` as the sole atomic boundary (already closed);
- DB version delivery cadence: next version;
- schema migration tooling (Flyway/Liquibase) and table-name prefix / multi-tenancy strategy;
- whether hotspot contention in large-fork counts is acceptable, or shard/batch from the first version;
- whether PostgreSQL `LISTEN/NOTIFY` is an optional accelerator, or unified polling.
