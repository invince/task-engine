# 14 - Monitor backend (third BackendOps)

> v1 had a monitor component (task lifecycle statistics persisted for query);
> v2 initially regressed to in-process Micrometer counters only
> (`MetricsLifecycle`, spring-boot-starter) plus point-in-time `BrokerStatus`.
> This chapter restores the missing piece as a **third aggregated backend
> component**, following the existing pattern: one backend aggregates all
> implementations that backend needs (`TaskBackendOps`, `WorkerBackendOps`),
> and code calls each separately.

## 1. Shape

```
EngineBackend (aggregate)
├── taskOps()     TaskBackendOps     storage + delivery (existing)
├── workerOps()   WorkerBackendOps   worker provisioning (existing)
└── monitorOps()  MonitorBackendOps  monitoring event store (new, default NoOp)
```

- `EngineBackend.monitorOps()` is a **default method** returning
  `NoOpMonitorBackendOps`, so existing custom `EngineBackend`
  implementations keep compiling unchanged.
- `StandardEngineBackendFactory.of(taskOps, workerOps, monitorOps)`
  (and the `of(taskOps, monitorOps)` convenience) builds the standard
  aggregate; the old 1/2-arg overloads delegate with NoOp monitor.
- `StandardAdapters.Backend.close()` closes all three components.
- `LocalTaskEngines.local(..., monitorOps)` is the local shortcut.

## 2. Implantation into lifecycle (no new engine path)

Monitoring is **not** a new engine execution path. `EngineImpl`, when the
aggregated backend carries a non-NoOp monitor store, splices
`MonitorLifecycle` in as the first engine-level `TaskLifecycle` hook.
`MonitorLifecycle` (core, `lifecycle` package) translates hooks to events:

| Hook | MonitorEventKind |
|---|---|
| `onSubmitted` | SUBMITTED (producer side) |
| `beforeExecute` | STARTED |
| `onRetry` | RETRIED (with error class/message, duration) |
| `onFailure` | DEAD_LETTERED (terminal; error recorded here) |
| `afterExecute` SUCCEEDED→SUCCEEDED, CANCELLED→CANCELLED, FAILED→FAILED | terminal w/ duration |
| `afterExecute` RETRY_SCHEDULED / DEAD_LETTERED | skipped (already emitted above; dedupe would also cover it) |

Semantics inherited from `docs/10`:

- Hook failures are isolated by `LifecycleChain`; `MonitorLifecycle`
  additionally swallows `record()` failures. **A monitor outage can never
  fail, retry or lose a task** — monitoring is observational only.
- A crash loses in-flight hook events (same as any hook). The ledger stays
  the source of truth; this store is its queryable copy. `BrokerStatus`
  remains the live point-in-time view; the monitor store is history.

Explicit wiring is also possible without the aggregate:
`List.of(new MonitorLifecycle(ops, queue))` as an engine hook.

## 3. SPI

```java
public interface MonitorBackendOps extends AutoCloseable {
    void record(MonitorEvent event);                 // idempotent on (queue,taskId,attempt,kind)
    List<MonitorEvent> list(MonitorQuery query);     // newest first, capped 10_000
    MonitorSnapshot snapshot(String queue, Instant since);
    default long purge(String queue, Instant before) { return 0; }
}
```

`MonitorEvent` carries **no payload/result** — ids, type, attempt, kind,
error type/message (truncated 1024), occurred/started instants, duration
(-1 when N/A). Monitoring must not become a second data store.

`MonitorSnapshot`: counts by `(typeId|kind)`, terminal count, avg/max
duration over terminal events, error count. Queryable counterpart of the
Micrometer counters; both can coexist (counters = live scrape, store =
history/audit).

Direct access from code (separate calls, per aggregation):

```java
backend.monitorOps().snapshot(queue, since);
engine.monitorEvents(new MonitorQuery(queue, null, MonitorEventKind.DEAD_LETTERED, null, 100));
```

(`EngineImpl.monitorOps()/monitorSnapshot()/monitorEvents()` delegate to
the aggregated backend.)

## 4. Implementations

| Module | Class | Notes |
|---|---|---|
| `monitor/monitor-local` | `InMemoryMonitorBackendOps(maxEvents=100_000)` | dedupe map + bounded list, oldest evicted; lost on exit. For tests/local/dev. |
| `monitor/monitor-jdbc` | `JdbcMonitorBackendOps(DataSource[, table])` | plain JDBC, durable `iw_monitor_event` like v1; `createSchema()` runs bundled `schema.sql`. |

### 4.1 JDBC table (`iw_monitor_event`)

```sql
CREATE TABLE iw_monitor_event (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue VARCHAR(128) NOT NULL, task_id VARCHAR(128) NOT NULL, fork_id VARCHAR(128),
  type_id VARCHAR(128) NOT NULL, attempt INT NOT NULL DEFAULT 0,
  kind VARCHAR(24) NOT NULL, error_type VARCHAR(256), error_message VARCHAR(1024),
  occurred_at TIMESTAMP NOT NULL, started_at TIMESTAMP, duration_nanos BIGINT NOT NULL DEFAULT -1,
  UNIQUE (queue, task_id, attempt, kind)   -- idempotency / dedupe
);
CREATE INDEX ix_monitor_query ON iw_monitor_event (queue, occurred_at);
CREATE INDEX ix_monitor_type  ON iw_monitor_event (queue, type_id, kind);
```

- **Dedupe** is the unique constraint; duplicate inserts fail with
  SQLState `23*`, which `record()` treats as success-noop (portable across
  PG/MySQL/H2/SQLite — no dialect-specific `ON CONFLICT`).
- Dialect notes: `GENERATED ALWAYS AS IDENTITY` targets H2/PG-style
  databases; MySQL needs `AUTO_INCREMENT` (one-line DDL change).
  `LIMIT ?` in `list()` targets H2/PG/MySQL; SQL Server needs `TOP (?)`.
  Retention is via `purge(queue, before)`; partition/drop by time for
  large installs (same guidance as `docs/11` §11).
- One insert per event on the worker thread. At very high throughput,
  batching/async queueing inside a wrapper implementation is the intended
  evolution (then `list/snapshot` are eventually consistent — document it
  on that implementation).

## 5. Tests

- Unit: `MonitorLifecycleTest` (core) — hook→event mapping, store-failure
  isolation; `InMemoryMonitorTest` — dedupe, snapshot math, eviction,
  purge; `JdbcMonitorTest` (H2) — same contract against a real database.
- Integration: `MonitorIntegrationTest` (conformance) — real local engine
  with aggregated monitor (in-memory and JDBC/H2): submit×3, one
  retry-then-success, one dead-letter; asserts SUBMITTED/SUCCEEDED/RETRIED/
  DEAD_LETTERED counts, error capture, and re-record dedupe through the
  `EngineBackend` aggregate.

## 6. Admin API (read-only, actuator)

Exposed on the existing `taskengine` actuator endpoint (`task-engine-admin` module):

```
GET /actuator/taskengine/monitor/{name}?since=&kind=&typeId=&limit=&format=
```

One read operation returns a full report (selectors can only express path segments, so a single
`/monitor/{name}` operation avoids ambiguous mappings):

| Param | Default | Constraint |
|---|---|---|
| `since` | 24h ago | ISO-8601 instant; invalid -> 400 |
| `kind` | all | `MonitorEventKind` (case-insensitive); invalid -> 400 |
| `typeId` | all | |
| `limit` | 20 | clamped to [1, 500] on the HTTP surface (backend cap stays 10k) |
| `format` | `full` | `summary` omits events |

Response: `{engine, queue, monitorWired, since, generatedAt, snapshot{terminal, errors,
avgDurationMs, maxDurationMs, counts[{typeId, kind, count}]}, events[{taskId, forkId, typeId,
attempt, kind, errorType, errorMessage, occurredAt, startedAt, durationMs}], eventsTruncated}`.

- `monitorWired=false` reports an unwired store (zeros, no events) so callers can tell it apart
  from "no events".
- `eventsTruncated` is set when `limit` was hit (request `limit+1` from the backend); incremental
  consumers re-query with `since`.
- **Read-only**: GET only. `purge` (a delete) stays on the Java API and is not exposed over HTTP;
  any future HTTP mutation belongs to the opt-in `taskengineMutations` endpoint, which is audited.
- Events never carry payload/result (see §3). Counts are sorted by `(typeId, kind)`.
- Tests: `TaskEngineAdminMonitorViewTest` (NoOp reporting, filtering, limit/truncation, summary,
  since window, unknown engine -> 404, invalid kind/since -> 400).
