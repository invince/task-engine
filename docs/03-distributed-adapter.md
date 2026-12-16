# 03 - Distributed adapter (task-engine-redis)

Goal: use Redis to implement fork/join semantics consistent with the local implementation, supporting multiple producers, multiple workers, node crashes, and rolling upgrades. Selection: **Redis Streams + Consumer Group + Lua** (Redis 6.2+, requires `XAUTOCLAIM`).

`task-engine-redis` implements only one `TaskBackendOps`: `RedisTaskBackendOps`.
It does not implement `RedisTaskBroker` / `RedisForkLedger`; the four semantic interfaces are provided by core's
`Standard*` adapters, and Redis is responsible only for `claim/ack/snapshot/apply/schedule/watch`.

The client choice does not bind to Redisson's collection objects (using its connection to send native commands is also acceptable, and it can be swapped for Jedis/Lettuce), one reason being that the delayed queue does not use Redisson's `RDelayedQueue`/`RScheduledExecutorService`: ① it serializes the entire object with the Redisson codec, whereas we pass envelope bytes (type contract separation); ② its expiration carry-over is a scheduling thread inside the client instance, invisible to our `apply` script and unable to be atomic with it (state and delayed copy must be written to disk by the same script, §6.4); ③ the target queue is `RBlockingQueue` rather than Stream+PEL, which is incompatible with the reclaim model. The self-built timer unified path likewise should not be mixed. The self-built ZSET+HASH delayed region is the same trade-off at version v2.

A blocking queue (`RBlockingQueue`) is not chosen as the core, because Streams natively provides:

- consumer group (one message is delivered to only one worker);
- Pending Entries List (PEL, unacknowledged messages are trackable);
- `XAUTOCLAIM` (reclaim after lease expiry);
- `XPENDING` / `XINFO` (monitoring and backlog analysis).

## 1. Topology

```
                 ┌────────────── Redis ──────────────┐
producer ───────►│ stream q:{orders}:stream          │
(engine)         │ delayed zset + payload hash       │
                 │ fork ledger (hash + results)      │
                 │ pub/sub channels                  │
                 └───────▲───────────────▲───────────┘
                         │               │
                   consumer group  ──────┘
                   ┌─────┴─────┐   ┌───────────┐
                   │ worker A  │   │ worker B  │
                   │ engine    │   │ engine    │
                   └───────────┘   └───────────┘
```

Node roles can be mixed: the same process can both submit and consume (`FULL`), or can act only as a producer or worker.
Join usually occurs on the producer node, but does not affect workers.

## 2. Key Layout

All keys use the `iw2:` prefix (configurable), and use the **hash tag `{queue}`** to ensure that keys for the same queue
fall on the same slot in Redis Cluster (required by Lua scripts).

| Key | Type | Description | TTL |
|---|---|---|---|
| `iw2:{orders}:stream` | Stream | Envelopes pending execution | Does not expire proactively; monitor backlog |
| `iw2:{orders}:group` | consumer group | Shared by all workers | - |
| `iw2:{orders}:delayed` | ZSET | member=`delayId`, score=dueAt(ms) | - |
| `iw2:{orders}:delayed:data` | HASH | delayId -> envelope bytes | Follows the ZSET |
| `iw2:{orders}:dlq` | Stream | Dead letters (envelope + error metadata) | Configurable |
| `iw2:{orders}:meta` | HASH | registry fingerprint, schema version, configuration fingerprint | - |
| `iw2:{orders}:fork:{forkId}` | HASH | fork state, counts, `version` | retention |
| `iw2:{orders}:fork:{forkId}:tasks` | HASH | taskId -> task state/attempt/error (excluding payload) | retention |
| `iw2:{orders}:fork:{forkId}:results` | LIST | Encoded successful results (appended by sequence) | retention |
| `iw2:{orders}:fork:{forkId}:children` | SET | Links to child forks | retention |
| `iw2:{orders}:fork:{forkId}:events` | PUB/SUB | join wakeup / cancellation broadcast | - |

Notes:

- `{orders}` is the hash tag; all fork keys and queue keys are in the same slot, so Lua can operate atomically.
- One queue per slot means the load of that queue is concentrated on one Redis slot. At larger scale, shard by queue name,
  rather than splitting one queue across multiple slots (which would lose atomicity).
- Fork keys get an `EXPIRE` set after settle; unsettled forks should also have a cap/alert to prevent leaks.
- The `version` in the fork hash is the optimistic lock for structural transitions (validated when `guard=REQUIRED`, see §6/`docs/13` §5); it is incremented on each successful `apply`.

## 3. Envelope

Stream entry fields (avoid bloating large fields; the payload is stored separately or directly as a field):

```
v=1
taskId=...
forkId=...
type=order.enrich
seq=42
attempt=1
payload=<base64/cbor bytes>          // or payloadKey pointing to HASH
submittedAt=169...
deadline=169...                      // optional
traceparent=...
tags=...
```

- The payload encoding is determined by `inputType` in the handler registry (CBOR by default).
- Do not pass Java class names, do not pass handler code; pass only `typeId`.
- **Java native serialization is prohibited**.

## 4. TaskBackendOps Mapping

| TaskBackendOps | Redis implementation |
|---|---|
| `claim` | `XREADGROUP GROUP ... STREAMS ... >` |
| `renew` | `XCLAIM ... JUSTID` resets idle |
| `ack` | `XACK` (optional `XDEL`) |
| `nack` | Delayed copy / DLQ / ack of the original message |
| `snapshot` | Projection read: fork hash (required) + specified task fields (transition path, single-field `HGET`); full read only for status/finalization |
| `apply` | One Lua script: validate version when REQUIRED, apply the plan, increment version (SKIP skips the comparison) |
| `results` | `LRANGE` + client sorts by sequence |
| `schedule` | `ZADD delayed` + `HSET delayed:data` |
| `watch` | `SUBSCRIBE` fork events; poll on failure |
| `publish` | `PUBLISH` fork events |

## 5. claim / renew / ack

```
XREADGROUP GROUP iw2:{orders}:group <instanceId>
           COUNT 1 BLOCK <claimTimeoutMs>
           STREAMS iw2:{orders}:stream >
```

- Priority lanes: streams are separated by lane (`iw2:{q}:stream:high|normal|low`, same slot), and consumer groups are built per lane; a worker claims by polling in high→normal→low order with short timeouts, and when the high-priority lane continuously has items the low lane may starve.
- Consumer name: `instanceId` (pod name + random suffix).
- Nodes in the same consumer group must use the same handler registry fingerprint.
- Each worker has a renewer scheduler, every `visibilityTimeout / 3`:

```
XCLAIM iw2:{orders}:stream iw2:{orders}:group <instanceId> 0 <id> JUSTID
```

Batch pipeline. `XCLAIM` resets the PEL idle time; without renewal the lease expires.

- ack is called by `StandardTaskBroker.complete(Completion)` after lifecycle hooks; Redis only executes
  `XACK`.

## 6. apply (core atomic boundary)

`RedisTaskBackendOps.apply` must be a single Lua script — when `guard=REQUIRED` the script header validates the version (below); when `guard=SKIP` (completion class) the version comparison is skipped, but attempt and terminal state are still validated inside the script (`STALE`/`DUPLICATE` are returned directly and do not count as conflicts), counts use atomic `HINCRBY` increments, and settle is determined in the same script after the decrement (see `docs/13` §5):

```lua
-- KEYS[1] = fork hash
-- ARGV[1] = expectedVersion
-- ARGV[2] = encoded plan (or expanded by mutation type)
local v = tonumber(redis.call('HGET', KEYS[1], 'version') or '0')
if v ~= tonumber(ARGV[1]) then
  return redis.error_reply('CONFLICT')
end

-- Execute according to the plan:
--   CreateFork    -> HSET fork hash (only when version=0)
--   Enqueue       -> XADD stream
--   SetTask       -> HSET tasks hash
--   AppendResult  -> RPUSH results list
--   UpdateFork    -> HINCRBY / HSET fork hash
--   WriteDeadLetter -> XADD dlq
--   LinkChild     -> SADD children + parent count
--   CancelSubtree -> recursively mark (limit depth)

redis.call('HINCRBY', KEYS[1], 'version', 1)
return 1
```

- All keys must be in the same slot; the script only performs state checks and writes, no network/large-object operations.
- Result bytes are encoded before entering the script.
- If the script fails midway, Redis does not automatically roll back; the script should complete all validation
  before execution, or use compensation markers. By design, plan mutations are required not to fail at runtime due to type errors.
- After `StandardForkLedger` receives `CONFLICT`, it re-executes `snapshot`, recomputes the plan, and retries a bounded number of times.

### 6.1 submit plan

`StandardForkLedger.onSubmit` generates:

```
CreateFork(spec)                         // only on the first time
UpdateFork(pending+1, submitted+1, sequence)
SetTask(taskId, QUEUED, sequence, idempotencyKey)   // task record (excluding payload)
Enqueue(envelope)
```

In Redis `apply`:

```lua
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'OPEN' then return redis.error_reply('FORK_CLOSED') end
local submitted = tonumber(redis.call('HGET', KEYS[1], 'submitted') or '0')
if submitted >= maxTasks then return redis.error_reply('FORK_FULL') end

local seq = redis.call('HINCRBY', KEYS[1], 'nextSequence', 1)
redis.call('HINCRBY', KEYS[1], 'submitted', 1)
redis.call('HINCRBY', KEYS[1], 'pending', 1)
redis.call('HSET', KEYS[3], ARGV[1], ARGV_TASK_RECORD)   -- tasks hash: QUEUED
redis.call('XADD', KEYS[2], '*', unpack(ARGV_ENVELOPE))
return seq
```

The `apply` script first executes the `HSETNX` for `CreateFork` (writing OPEN, version=0), then executes the above
validation/submission fragment; therefore state necessarily exists. `seal()` directly DONE's an empty fork.

### 6.2 onStart plan

`StandardForkLedger.onStart` generates `SetTask(RUNNING, attempt, owner)`;
Redis `apply` validates:

```lua
local forkState = redis.call('HGET', KEYS[1], 'state')
if forkState == 'CANCELLED' then return 'SKIP_CANCELLED' end

local t = cjson.decode(redis.call('HGET', KEYS[2], ARGV[1]) or '{}')
if t.state == 'SUCCEEDED' or t.state == 'FAILED'
   or t.state == 'CANCELLED' or t.state == 'DEAD_LETTERED' then
  return 'SKIP_TERMINAL'
end
if tonumber(t.attempt) > tonumber(ARGV[2]) then
  return 'SKIP_STALE'
end
```

On redelivery, attempt is computed by the worker: `max(envelope.attempt, deliveryCount)`.
Terminal / stale deliveries are `XACK`ed directly and not executed.

### 6.3 complete plan

`StandardForkLedger.onSucceed` generates:

```
SetTask(SUCCEEDED, attempt, finishedAt)
AppendResult(sequence, resultBytes)
UpdateFork(succeeded+1, pending-1)
UpdateFork(DONE, settledAt)        // condition: SEALED and pending == 0
```

In Redis `apply`:

```lua
local t = cjson.decode(redis.call('HGET', KEYS[2], ARGV[1]) or '{}')
if t.state == 'SUCCEEDED' then return 'DUPLICATE' end
if tonumber(t.attempt) ~= tonumber(ARGV[2]) then return 'STALE' end

redis.call('HSET', KEYS[2], ARGV[1],
  cjson.encode({state='SUCCEEDED', attempt=ARGV[2], finishedAt=ARGV[5]}))
redis.call('RPUSH', KEYS[3], ARGV[3])
redis.call('HINCRBY', KEYS[1], 'succeeded', 1)
local pending = redis.call('HINCRBY', KEYS[1], 'pending', -1)

if pending == 0 and redis.call('HGET', KEYS[1], 'state') == 'SEALED' then
  redis.call('HSET', KEYS[1], 'state', 'DONE')
  redis.call('HSET', KEYS[1], 'settledAt', ARGV[5])
  redis.call('PUBLISH', KEYS[1] .. ':events', 'settled')
end
return 'OK'
```

Then `StandardTaskBroker.complete(completion)` executes `XACK`.

### 6.4 retry plan

`StandardForkLedger.onRetry` generates:

```
SetTask(READY, attempt+1, error, visibleAt)
```

Redis `apply` in the same script:

1. validate attempt;
2. write state/error to the tasks hash;
3. `ZADD delayed dueAt delayId` + `HSET delayed:data delayId nextEnvelope`;
4. increment version.

```lua
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[2], ARGV[3])
```

`pending` is unchanged. The original message is discarded by `ack`.

### 6.5 fail plan

`StandardForkLedger.onFail` generates:

```
SetTask(FAILED/DEAD_LETTERED, attempt, error)
WriteDeadLetter(envelope, error)
UpdateFork(failed+1, pending-1)
UpdateFork(DONE, settledAt)        // condition: SEALED and pending == 0
```

Redis `apply` writes the tasks hash, `XADD dlq`, updates counts, and settles, all in the same script.
Thus the A13 "DLQ inconsistent with onFail" gap is resolved by `apply` atomicity.

### 6.6 seal / link / cancel

- `seal`: `UpdateFork(SEALED)`; if `pending == 0`, the same plan also sets `DONE`.
- `link`: `LinkChild(child)` + parent `pending++/links++` + child `parent`; same plan.
- `cancel`: `UpdateFork(CANCELLED)` + `CancelSubtree`; Lua recursively visits children,
  with a depth limit; the `PUBLISH` event is completed by `TaskBackendOps.publish` or within the plan.
- Single-task cancellation: `SetTask(CANCELLED)` + `pending--` (if not yet started),
  `cancelRequested` for in-flight checks.

## 7. snapshot / results / join

### 7.1 fork hash fields

```
version      optimistic-lock version (for structural validation)
state        OPEN | SEALED | DONE | CANCELLED
pending      number of obligations (tasks + link)
submitted
nextSequence monotonic sequence (join result ordering)
succeeded
failed
cancelled
links
createdAt
settledAt
parent      parent forkId (optional)
maxTasks
resultMode
```

`snapshot(fork, projection)` reads by projection and returns an immutable snapshot: the transition path reads only the fork hash + specified task fields; only `SnapshotProjection.full()` reads the fork hash, tasks hash, children set, and results length all at once (only for `status()`/join finalization semantics). An unknown fork returns an empty snapshot with `version=0`, and projection applies the same way.
**Projection read requirement**: the state-transition path must not read the entire tasks hash (O(n) per step); `snapshot` should return by projection (fork counts/state + the task record for this step); the full read above is only the semantic definition for `status()` and join finalization. Dependency on the fork `version` for completion-class transitions can be weakened (atomic increments + attempt validation), while structural transitions retain version validation, subject to load testing (see `docs/13` §4).

### 7.2 join waiting algorithm

```
snapshot = ledger.snapshot(forkId)
if snapshot.terminal: return build(snapshot)

subscription = signalBus.subscribe(channel)
snapshot = ledger.snapshot(forkId)        // subscribe before reading, to avoid lost wakeups
if snapshot.terminal: return build(snapshot)

loop until deadline:
    await signal or pollInterval
    snapshot = ledger.snapshot(forkId)
    if snapshot.terminal: return build(snapshot)

return partial(TIMED_OUT, snapshot)
```

- pub/sub may lose messages, so there is a `joinPollInterval` (default 2s) as a fallback.
- When `watch` defaults to no-op, poll directly.
- join does **not delete** the fork; multiple waiters can join simultaneously; after retention expires it returns `EXPIRED`.
- Results are sorted by `sequence`: decode and sort after `LRANGE results`.

### 7.3 Result storage

- `RPUSH` only when `resultMode != NONE`.
- Limits: `maxResultBytes` / fork `maxTasks`; exceeding them is fatal, to avoid a single result blowing up Redis.
- `PER_TASK` reserved: the task terminal state is `PUBLISH`ed inside the `apply` Lua script (same script; a subscriber then re-reading the ledger is guaranteed to see the terminal state),
  channel `fork:<forkId>/task:<taskId>/settled`, payload carries only taskId/state; after waiting, `TaskHandle`
  reads state/result reference from the tasks hash. The publish path is reserved for implementation in this phase; whether subscribe/handle enters the first version is still under discussion.

## 8. Delayed retry promotion

scheduler = a **periodic promotion loop thread** in the engine background (started when `schedulerEnabled=true`). Redis itself has no timer and does not automatically carry items over when they expire; someone must periodically check the delayed ZSET and move expired copies back to the stream. **By default the main producer layer pulls**: producer replicas may each run a promotion loop (running multiple is also safe; Lua atomicity guarantees a copy is promoted only once, and the cost of empty polling is acceptable), so the main producer is no longer a single point of failure. Tentatively so; if the idle-spin cost becomes a problem in the future, add a leader-election lock to leave only one puller, with the interface unchanged. Loop body:

```lua
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 50)
for _, id in ipairs(ids) do
  local env = redis.call('HGET', KEYS[2], id)
  if env then
    redis.call('XADD', KEYS[3], '*', unpack(cjson.decode(env)))
    redis.call('HDEL', KEYS[2], id)
  end
  redis.call('ZREM', KEYS[1], id)
end
return #ids
```

- All nodes with `schedulerEnabled=true` run; Lua atomicity guarantees the same item is promoted only once.
- If the cluster has no scheduler node, delayed retries will not advance; operations documentation must emphasize this.

## 9. Crash and reclaim

- Worker crash: the renewer stops, and PEL entries idle beyond `visibilityTimeout`.
- Any worker may periodically execute:

```
XAUTOCLAIM iw2:{orders}:stream iw2:{orders}:group <instanceId>
           <visibilityTimeoutMs> 0-0 COUNT 10
```

- Reclaimed messages enter this worker's queue; delivery count increases; `onStart` uses attempt fencing.
- If delivery count exceeds `maxDeliveries`: `StandardForkLedger.onFail` generates a failure plan, *(status: the knob exists in `RedisBackendConfig` but is not yet read on the claim path — wiring or removal pending, see `08` A14)*
  `apply` writes the DLQ + counts, then `XACK`.
- No manual recovery API is needed.

## 10. Rolling upgrade and handler versions

- The `meta` hash stores the registry fingerprint. At engine startup it is compared, and inconsistency fails fast.
- Upgrade strategy:
  1. **When oneshot is the norm there is no upgrade problem**: each spawned Job Pod starts with the template image at that time, naturally the latest version;
  2. **PERMANENT defaults to B (retire and drain first, then replace)**: put the old worker into retiring state (`retire()`, no longer claims,
       finishes in-flight work and exits itself, i.e. thread termination within the process), and the new version fills in with new workers — the actual deployment shape (how Deployment scale-down/
      rolling update coordinates) is undecided, and the complete rolling-upgrade plan is still under discussion;
  0. **Release order (prerequisite)**: the main producer is always released first — the new-version main producer starts first and updates the queue meta fingerprint,
      then old workers are retired and new workers started (meta writer rules see `01` §5.4).
  3. When the contract changes substantially, switch to a new type name (e.g. `order.enrich2`), with old and new types co-registered, retained as option A.
- Consumer group names may carry a version (`iw2:{orders}:group:v2`), to avoid new and old nodes competing for incompatible messages.

## 11. Operations

**Redis requirements**

- Redis 6.2+ (`XAUTOCLAIM`); 7.x recommended.
- AOF must be set to `always` (`everysec` has a window of up to about 1 second of lost writes, conflicting with the decision of "no lost tasks"):
  even confirmed commits may be lost in a failure. **Decision (user)**: enable `appendfsync always` (the simplest strong-durability approach, at the cost of reduced write throughput across the machine). Note it covers only the single-machine crash window; the replication window of master-replica failover is handled separately on critical writes (after the submit/seal `apply` with `criticalWrite=true`) by executing `WAIT <n> <timeout>` to wait for replica acknowledgement; the two together are complete.

**Configuration ownership (do not mix them up)**: `appendfsync` is an operations item in the Redis server configuration file (`redis.conf`); library code at most does `CONFIG GET` at startup and warns, it does not change it for you; the replica count/timeout for `WAIT` is backend configuration of `RedisTaskBackendOps` (default: wait for 1 replica), and core only marks which plans are critical writes and hard-codes no Redis parameters. Sentinel connection parameters (master name, sentinel node list) are likewise backend configuration passed in via the client. See `08-atomicity-and-invariants.md` §3.

**Failover testing (deferral, decided 2026-12-16)**: a true Sentinel failover test (three sentinels + replica promotion under Testcontainers) is intentionally not in the suite. Orchestrating deterministic failover timing in CI is slow and flaky relative to its value: the failure modes it would prove are already covered by the CLIENT PAUSE partition case, the AOF/online-restart chaos cases, and the critical-write `WAIT` semantics above. Revisit when a multi-node Sentinel deployment is actually operated, or after a real failover incident; until then the conformance registry marks F5 as deferred rather than covered.
- Redis Cluster: hash tags already guarantee the same slot; one slot per queue, sharded by queue.
- Connection pool: multiple engines against the same Redis share one client/connection pool (logical isolation relies only on the queue prefix); do not build a separate pool per engine (see `docs/13` §6).
- Memory: stream backlog + PEL + fork state/results; fork retention and result limits must be set.

**Monitoring**

- `XLEN stream`, `XPENDING` (min/max id, consumer, idle), `XINFO GROUPS` (lag);
- delayed ZSET length and earliest dueAt;
- DLQ length;
- fork open/pending counts and join wait duration;
- reclaim counts, delivery count distribution;
- `apply` conflict counts (version contention).

**Stream cleanup**

- Do not blindly `MAXLEN`/`XTRIM` while there is still pending; reclaim/ack first, confirm PEL, then clean up.
- Recommended: do not trim automatically, rely on ack + monitoring; or use a conservative cap together with alerts.

**Autoscaling**

- v2 core defines only the `WorkerBackendOps` interface and does not depend on a K8s client; the optional module `task-engine-k8s` provides the real implementation (both kinds build Pods with a Job-per-worker; the difference is only whether the loop inside the Pod is resident), or install `NoOpWorkerBackendOps` and hand scaling to an external mechanism (such as Deployment + KEDA/HPA). The two queue shapes are expressed with the same worker program:
  a resident queue uses a long-running worker (`EAGER + PERMANENT`, scalable by adding/removing Jobs from the library backend, or externally hosted by a Deployment); a large-task queue pulls up
  oneshot Jobs by backlog (`LAZY + ONESHOT`, one task per Pod). On scale-down, `pause`/drain first,
  letting in-flight tasks complete. For in-process slot management see `01` §5.2.

**Security**

- Redis is not exposed to the public network; TLS + ACL; each engine has an independent prefix; only trusted producers are allowed.
- Payloads use an allow-list codec; polymorphic deserialization is prohibited.
- Set hard caps on payload/result size, fork maxTasks, and retention.

## 12. Guarantees and limitations

**Guarantees**

- at-least-once; terminal tasks will not be double-counted due to redelivery (fencing).
- Invariant: before ack, the task terminal state or the next durable copy already exists.
- A fork settles only after pending reaches zero; join is idempotent and repeatable.
- After a worker crash, reclaim is performed by the lease, with no manual recovery needed.
- Version validation in `apply` guarantees plan atomicity; conflicts are recomputed by core.

**Not guaranteed**

- exactly-once;
- strict FIFO / fairness;
- cross-queue atomicity;
- reliable pub/sub delivery (there is a poll fallback);
- availability when Redis is entirely unavailable (depends on Redis HA);
- complete clock synchronization (critical ordering depends on Redis atomic operations, not on node clocks).

## 13. Windows requiring chaos-test coverage

| Scenario | Expected |
|---|---|
| Execution succeeded, apply already written, crash before ack | Message redelivered; onStart sees terminal state → ack, no double counting |
| Delayed copy already written, crash before ack | Delayed message, after promotion, executes one extra time; result still recorded only once |
| Worker long GC / pause | Lease reclaimed by another; original result discarded by fencing |
| Redis master-replica failover / brief unavailability | Client retries; at-least-once; fork not lost (AOF) |
| Cancellation and success racing | Terminal state first-writer-wins, recorded only once |
| Child fork and parent fork settle simultaneously | Parent is DONE only after the child link completes |
| join after retention expiry | Returns EXPIRED, does not throw an undefined exception |
| Concurrent submit/complete version conflict | One apply succeeds, the other retries after re-reading snapshot |

## 14. K8s worker provisioning: custom template + PERMANENT self-healing

`K8sWorkerBackendOps` builds each worker as a Job (one per worker unit, both kinds).

**Custom template (v1 parity).** `K8sWorkerConfig.templateYaml` (builder: `.templateYaml(...)` or `.templateFromConfigMap(client, ns, cm, key)` — the v1-style ConfigMap self-load) supplies a base `PodTemplateSpec`. The backend overlays on top: `TASKENGINE_QUEUE/KIND/WORKER_ID` + config/spec env (template env kept as defaults, ours win by name), resolved worker image/command, and `iw2-*` labels (template labels/annotations kept, ours win). Everything else in the template passes through: resources, volumes, serviceAccountName, nodeSelector/affinity/tolerations, initContainers, and non-`worker` containers. Without a template the Job is exactly the historical programmatic one.

**PERMANENT self-healing (1+2).**
1. Pod level: PERMANENT Jobs use `restartPolicy: OnFailure` + `backoffLimit = K8sWorkerConfig.permanentBackoffLimit` (default 6), so a crashed container restarts in place and repeated pod failures are retried by the Job controller. ONESHOT stays `Never`/`0` — a finished or crashed one-shot is never silently re-run (at-least-once is the broker's job, not the Job's).
2. Control plane: `WorkerSupervisor` runs a 5s reconcile loop against `workerOps.list()` — slots whose handle vanished or whose Job reports STOPPED/LOST (Failed condition or failed>0 with nothing active maps to `WorkerState.LOST` in `toInfo`) are dropped and demand is re-evaluated, so a worker that dies in another process (node loss, Job failure past backoffLimit) is respawned. The same loop is harmless for the local thread backend, whose `list()` already reflects thread liveness.

Tests: `K8sTemplateAndRestartTest` (template merge precedence, per-kind restart policy/backoff, Failed→LOST) and `WorkerReconcileIntegrationTest` (vanishing cluster worker is reconciled and respawned).
