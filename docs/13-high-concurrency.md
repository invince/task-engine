# 13 - High concurrency: locks, projection reads, version, and storage ceilings

> This document summarizes the high-concurrency conclusions (read together with `01` §4.0/§5).
> Assumption profile: production has roughly 50 pools; in Redis mode only 1 is a main pool (small volume), the rest are in-JVM local pools,
> and tasks are eventually persisted. This document is a **forward-looking design**: at the current scale it is not a problem, but the interfaces must be decided correctly now,
> and deeper optimizations follow load tests (see §9). The normative provisions are in `01` §4.0; this document explains the reasons and costs.

## 1. Basic model (fork / state / pending)

- **Fork** = the batch scope of one fork/join: `OPEN` (accepting tasks) → `SEALED`
  (closed) → `DONE` (terminal state once pending reaches zero) or `CANCELLED` at any time.
- **pending** = a number: the count of non-terminal tasks in this fork (plus, in the extension phase, child fork link counts; v2.0 counts only tasks).
  A retrying task still counts (join is not spuriously idle); once pending reaches zero after `seal`, it settles.
- **Fork-header count read frequency** (`01` §3.7, `03` §7.1): `pending` and `state` are read on every transition and on every join poll;
  `version` is read for structural-class operations; `submitted/nextSequence` on every submit; `succeeded/failed/cancelled`
  are written as increments only, and read at wrap-up/join time.
- **Task hash (state table)**: Redis `fork:{id}:tasks`, one field per task (state/attempt/error/sequence/
  idempotency key); stores no payload (that is in the stream) and no result values (those are in results). Purpose: look up state by taskId,
  fencing comparison, deduplication, assembling the join failure list, deleted as a whole with the fork's retention.

## 2. Lock model: one lock per fork, write-only locking

- **One lock covers the fork header**: pending updates, state/seal, counts, and the settle decision are all within the same atomic boundary.
  It must not be split into two locks (one for pending, one for state would reproduce the seal race of §3). In the data layout, pending is an independent field
  sharing the synchronization domain with the fork header. The three backends are respectively: local `ForkRecord.lock`, Redis Lua serialized execution,
  and a JDBC fork row lock. Granularity is a single fork; multiple forks never block each other.
- **Lock writes only**: join reads and waiting hold no lock. A read snapshot requires instantaneous consistency (state+pending+version at the same instant),
  locally a brief lock-taking copy then release, Redis/JDBC naturally consistent via a single command/single-row SELECT; the wait loop is outside the lock.
- **Reads need no strong consistency**: join polling being a few milliseconds late does not matter — what finally flips it to DONE is the in-lock decision
  (sealed && pending==0), not an old value read outside the lock. With pending=0 before seal, completion is still not misjudged.
- **Deadlock boundary**: same-thread reentry relies on `ReentrantLock`; the critical section only does field increments/decrements, runs no handler, and blocks on no callback
  (settle notifications are outside the lock); cross-fork operations (parent-child links and subtree cancels when the extension is enabled) use a global fixed lock order (`08` A9/A10).

## 3. The seal race

Seal and submit concurrent: whoever enters the atomic boundary first wins. Submit wins first → seal only closes the gate (`SEALED`, waits for this
task before settling); seal wins first → submit throws `ForkClosedException`, never enqueues quietly.
The dangerous timing is "read OPEN/pending=0, then a submit cuts in, the fork is already DONE and the task is only then enqueued" —
the atomic boundary (Redis Lua judging state, the local lock, JDBC `WHERE state='OPEN'`) eliminates this window.
Note `join()` automatically seals by default: when other threads are still submitting, the coordinator uses an explicit `seal()` or `autoSeal=false`.

## 4. Snapshot projection reads (question 1, decided)

Every transition needs a snapshot (`LedgerPolicy` as a pure function consumes the snapshot), but 90% needs only the fork header + a single task:

| Trigger | Needs of the fork | Needs of the task |
|---|---|---|
| onSubmit | state, submitted/maxTasks, nextSequence | Existence check by idempotency key |
| onStart | state (CANCELLED?) | This one (terminal? attempt?) |
| onSucceed/onRetry/onFail | counts, state (settle) | This one (attempt/terminal state) |
| seal | state, pending | None |
| Single-task cancel | state | This one |
| fork.cancel | state | Children set (rarely the full set) |
| Join polling | counts, state/version | None (full set only when assembling at wrap-up) |

The interface has been changed in `01` §4.0: `snapshot(fork, SnapshotProjection)`, factories `forkOnly()/task(id)/full()`;
the single-parameter overload retains `full()` only for status/join wrap-up. Reading all tasks on the transition path in full is O(n) per step,
and is forbidden as the default path for large forks (`03` §7.1). Re-reading and validating inside apply (see §5) does not contradict projection reads:
apply does not trust the snapshot and re-judges state/attempt inside the atomic boundary.

## 5. Version and guard (question 2)

- Version is the fork header's optimistic-lock counter: **+1 on every successful apply** (guard=SKIP also increments, only skipping the comparison),
  not incremented on failure; claim/renew/ack/delayed promotion do not change it.
- The conflict scope is only the **fork header's mutable fields** (state/counts/nextSequence/maxTasks/links).
  Task records are split per taskId, so A/B handling different tasks has zero task-level conflicts (redelivery is governed by attempt fencing).
- Split the guard by transition (`01` §4.0): structural class (create/submit/seal/link/fork.cancel) `REQUIRED`
  version validation, conflict → projection re-read, recompute, bounded backoff; completion class (onStart/onSucceed/onRetry/onFail,
  single-task cancel) `SKIP` — counts rely on atomic increments inside apply, a condition mismatch returns a domain result
  (`STALE`/`DUPLICATE`/`SKIP_*`), settle is judged in the same script after the decrement, zero-conflict retries.
- Sequence is allocated only at submit; the completion class does not contend for numbers. Observation: `worker.apply.conflicts` records only REQUIRED.
- The principle is unchanged: pending is a separate atomic-increment field, reads tolerate old values, the in-lock decision rules (§2).

## 6. Redis load

- Round trips per attempt: submit is 1 apply, worker claim/onStart/completion/ack 1 each, renewal batched via pipeline.
  Already converged to the target value. With high parallelism on the same fork, the cost is serialized queueing execution, not an error.
- **Structural ceiling**: one queue, one slot, all Lua executed serially by a single Redis thread. Beyond scale, only splitting queues works
  (multiple engines + routing; the same queue does not split slots), or switching backends.
- **AOF**: `appendfsync everysec` is the default (a crash loses at most about 1 second of confirmed writes); `always` halves throughput,
  reserved for strongly durable queues. See `08` §3 for the lost-write window.
- **Memory**: stream entries are retained until trim even after ack; results/DLQ each hold a copy; controlled via the `NONE` mode,
  retention, `maxResultBytes`, and trim.
- **Connection pool**: multiple engines on the same Redis share one client/connection pool; the backend namespaces only by queue.
- **Batch submit**: one apply per batch is the current shape; large batches can use one plan carrying multiple `Enqueue` items
  persisted at once — an implementation-period optimization, verified by load tests (`04` §1.3).

## 7. Large-fork governance: maxTasks and chunks

- The task state table grows linearly with the number of tasks in a fork (each field carries dictionary overhead, more expensive after encoding conversion past a threshold);
  writing a single entry stays O(1), unaffected; what is expensive is storage and (the full read already eliminated by projection reads).
- `maxTasks` is a **hard cap**: when full, submit throws; the ledger does not roll over automatically. The caller splits batches:
  pre-slice (each fork joined independently, then stitched at the application layer) or, in streaming, proactively seal and open a new fork near the cap.
- Analogous to database partitions: the per-block cost is amortized the same way; the difference is there is no transparent cross-block query,
  aggregation happens at the application/routing layer (`RoutedFork`), and retention/terminal states are per-fork independent.
- Retention counts from settle (not from creation): after DONE, task records are retained in full (the repeated-join failure list,
  redelivery deduplication, and by-judgment-key queries depend on them), deleted as a whole at expiry; an unsettled fork relies on caps/alerts to prevent leaks.
  Remaining content is in `01` §3.4 (compact record format).

## 8. Local-profile differences

How the same contract behaves in the local variant: the fork lock serializes apply, `snapshot` projection-filters and copies (copy volume inside the lock drops after the change),
projection reads apply likewise; with a bounded queue `BLOCK`, producer/join deadlock risk see `02` §9.
There is no cross-process persistence locally; everything is lost on JVM exit (by positioning, not a high-concurrency problem).

## 9. Verification thresholds and open items

Load-test baseline (`04` §1.3): how small-task throughput varies with concurrency, memory and join time at fork scales of 1k/10k/100k,
Redis round trips per task, payload-size impact. Key metrics: `worker.apply.conflicts` (REQUIRED class),
single-slot Lua queueing latency, before/after comparison of projection reads.

Measured baseline (2026-12-13, GB10 host; tiny integer tasks; `EngineBenchmark` in the conformance module;
local = in-process backend, redis = `redis:7-alpine` on loopback, WAIT 0):

| backend | concurrency | fork size | submit | join | end-to-end rate |
|---|---|---|---|---|---|
| local | 1 | 1k | 61 ms | 44 ms | 9,524/s |
| local | 1 | 10k | 404 ms | 947 ms | 7,402/s |
| local | 4 | 1k | 97 ms | 5 ms | 9,804/s |
| local | 4 | 10k | 1,706 ms | 42 ms | 5,721/s |
| local | 16 | 10k | 3,116 ms | 10 ms | 3,199/s |
| redis | 1 | 1k | 2,321 ms | 1,050 ms | 297/s |
| redis | 1 | 10k | 17,919 ms | 2,064 ms | 500/s |
| redis | 4 | 1k | 2,216 ms | 29,753 ms | 31/s |
| redis | 16 | 10k | 20,078 ms | 29,901 ms | 200/s |

Observations: local submit contends on the fork lock (rate falls as
concurrency rises at 10k); Redis submit is one Lua apply per task
(~500/s, no bulk pipelining yet).

**Re-measured 2026-12-16 (after the graceful-stop fix; GB10, same harness):**

| backend | concurrency | fork size | submit | join | e2e rate |
|---|---|---|---|---|---|
| redis | 1 | 1k | 4,514 ms | 51 ms | 219/s |
| redis | 1 | 10k | 31,443 ms | 153 ms | 316/s |
| redis | 4 | 1k | 2,242 ms | 7 ms | 445/s |
| redis | 4 | 10k | 24,905 ms | 102 ms | 400/s |
| redis | 16 | 10k | 29,147 ms | 60 ms | 342/s |

**Root cause of the former concurrency>=4 join degradation (~30 s at 1k)**: the
supervisor's scale-down path issued a GRACEFUL stop, which the local worker
backend implemented as `Thread.interrupt()`. The interrupt landed inside
in-flight Redis socket I/O, crashed the worker mid-delivery, and stranded that
delivery in the PEL until the 30 s visibility timeout reclaimed it. Evidence:
`INFO commandstats` showed ~74 empty `XREADGROUP`/`XAUTOCLAIM` per task at c4
vs ~2 at c1, and a fork timeline showed ~297/300 tasks done in 3 ms with the
last few pending for exactly 30 s. Fix: GRACEFUL stop is now cooperative (the
supervisor marks the slot stopping; the worker exits at the next loop boundary
after finishing the current delivery); only ABORT interrupts. Gates in
`EnginePerfGateTest` are tightened to the new baseline (~4x headroom).

**B4 (2026-12-16)**: payload size vs throughput at c4/500: 16 B → 397/s,
1 KB → 453/s, 64 KB → 297/s (large payloads cost ~30% at 64 KB, codec + Redis
bytes). Join wake-up: since 2026-12-16 join subscribes to the ledger `SignalBus`
before its first snapshot and waits on the notification, capped by
`joinPollInterval` (default 200 ms) as the poll fallback. The local backend
implements the SignalBus (in-process watchers); the Redis backend still
leaves it a no-op, so distributed join remains poll-bound there (measured
23 ms average at a 5 ms poll and 52 ms at a 50 ms poll). Implementing the
Redis subscriber is a candidate improvement, not done.

**B2**: the 100k-fork case stays benchmark-only (manual `EngineBenchmark`);
CI keeps the 20k-fork completion test (`LocalConformanceTest`, ~13 s). 100k is
too slow/heavy per CI run to gate on.

Open: load-test verification conclusions for the guard scheme; plan merging for bulk submit;
streaming `ResultSink` (large-fork results not fully loaded into memory); the JDBC large-fork count hotspot shard
(`11` §11); compact task-record encoding; stream trim strategy and
retention defaults.
