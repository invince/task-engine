# Task Engine — Design Draft

[中文](README.cn.md)

> Status: M1–M3 implemented (core/local/Redis/K8s/starter, routing, lifecycle, outbox, chain, DLQ read API, Actuator + admin, TCK/chaos/perf baseline); see `conformance/conformance-tests.md` for the test inventory.
>
> Goal: build around the **fork / join** model a
> **local implementation** and a **distributed implementation** that share one API, one semantics, and one contract test suite.

## 1. Core idea

The whole design is two things:

- **fork**: throw a batch of tasks into a shared queue and let workers process them in parallel;
- **join**: wait, per batch, for all of them to finish and collect results or failures.

Both are first-class abstractions here:

```
producer                          engine                         worker
   |-- fork(options) -------------->|                               |
   |-- submit(TaskType, input) ---->| envelope --> queue/stream ---->| claim
   |                               |<---- ledger (counts/results) --| execute
   |-- seal() -------------------->|                               |
   |-- join(timeout) ------------->|---- wait for settle --------->|
   |<---- JoinResult<R> -----------|                               |
```

One-sentence model:

> **Task is data, Handler is code, Fork is the join boundary, Engine is broker + worker budget.**

## 2. Motivation

Mature blocking-queue worker models (shared queue, parallel processing, group waiting, retry, cancellation, virtual threads, crash recovery) tend to leak implementation details into the API. Common problems and the countermeasures:

| Pain point | Root cause | Countermeasure |
|---|---|---|
| Distributed tasks must be serialized whole; framework beans cannot be injected | task object = execution logic + data, shipped together | messages carry only `typeId + payload`; handlers are registered on each node |
| Waiting on an empty batch polls to guess "are there more tasks?" | the batch has no "closed" boundary | explicit `seal()`; deterministic `join()` semantics |
| Results are one-shot and cannot be re-read | futures live in an in-memory map | Fork ledger is persistent; join is idempotent, repeatable, and resumable after a timeout |
| Tasks must complete their own future or error | tasks drive futures | handlers simply `return` a result; throwing means failure |
| Monitoring is a global static singleton | monitoring lives in the core | per-engine events/metrics, no static state |
| Backend differences leak into the core; two behaviours | unclear core/adapter boundary | one `TaskBackendOps` SPI plus standard adapters in core |
| Crash recovery is manual | no unified model for lease/pending/ack | lease + automatic reclaim + attempt fencing |
| Retry/ack/crash-window semantics are unclear | no uniform commit rule | the "persist a copy first, then ack" invariant |

Conclusion: keep the fork/join kernel, redo the boundaries.

## 3. Design principles

1. **Data/control separation**: payload is data; the handler is code on the node; code never crosses the wire.
2. **Fork is the only join boundary**: no implicit groups, no "guessing whether more tasks are coming".
3. **Explicit state machines**: every Fork/Task transition is idempotent and replayable.
4. **At-least-once**: no exactly-once promise; handlers must be idempotent; attempt is the fencing token.
5. **Result storage is an explicit cost**: `NONE` / `AGGREGATE` / `PER_TASK`.
6. **Cancellation is cooperative and best-effort**: it provides no transactional rollback.
7. **core API has no framework dependency, but the first release strongly integrates Spring**: core interfaces stay plain Java (no framework annotations); the supported assembly path is the Spring Boot starter — handlers are created/injected by the container (no static context lookup needed); manual non-Spring wiring works but is not a supported promise. A future IoC abstraction only swaps the assembly layer.
8. **Observability is per-engine**: no static singletons; multiple engines per JVM supported.
9. **The local implementation is not a toy**: it implements the same semantics as the distributed one and serves as its behaviour testbed.
10. **Structured fork (extension)**: linked child forks are reserved as an extension and not implemented in the first release; automatic chaining is provided by the optional pipeline module, with no special pool type.

## 4. Module plan (to be implemented)

```
task-engine/ (parent)
  task-engine-core                    # API + kernel + both BackendOps SPIs + standard adapters, pure Java 21
  task/                               # task-level backends (compose a complete unit with core)
    task-engine-task-local            # LocalTaskBackendOps (pure in-memory, no extra dependencies)
    task-engine-task-redis            # Redis Streams + Lua (RedisTaskBackendOps)
  worker/                             # worker-level backends
    task-engine-worker-local          # LocalWorkerBackendOps (threads)
    task-engine-worker-k8s            # K8sWorkerBackendOps (one Job per worker, optional)
  codec/
    task-engine-codec-jackson         # Jackson JSON/CBOR implementation (SPI lives in core)
  task-engine-spring-boot-starter     # thin starter: bundles core + task-local + worker-local + codec-jackson by default
  task-engine-admin                   # DLQ view/replay/discard tooling (separate module)
  task-engine-conformance             # contract test suite (TCK, built at first-release closeout: impl -> demo -> Testcontainers green)
  task-engine-pipeline                # optional: stage chains, atomic continuation (see docs/12)
  task-engine-demo                    # next version: simple demos + Testcontainers (real Redis) integration tests
  docs/
```

Assembly rule: `core + any one task implementation + any one worker implementation + one codec` = a complete engine; the default bundle (starter) is `core + local-task + local-worker + jackson-codec`, runnable out of the box. The starter is **thin**: redis/k8s take effect only when the user explicitly adds those modules.

Version management (decided): all dependency and plugin versions are managed explicitly by the **root parent POM** (`dependencyManagement` + properties); no external BOM is imported (neither Spring Boot's nor Jackson's BOM is pulled in wholesale) — look at the root in one place to know every library's version, and upgrades stay traceable; the accepted cost is manual alignment of library versions at upgrade time (notably Jackson must be aligned to the root's single property with Spring Boot's built-in version).

Dependency direction:

```
examples / spring / redis / local  --->  core
conformance                       --->  core + local + redis
core                              --->  JDK (+ slf4j)
```

`core` never depends on any adapter.

## 5. API tour

### Concise version (default local bundle, one-line assembly)

```java
TaskType<LoadReq, Loaded> LOAD = TaskType.of(
        "order.load", LoadReq.class, Loaded.class,
        (req, ctx) -> loader.load(req));

EngineConfig config = EngineConfig.builder()
        .queue("orders").role(Role.FULL).concurrency(8).build();

try (TaskEngine engine = LocalTaskEngines.local(config, HandlerRegistry.of(LOAD))) {
    Fork<Loaded> fork = engine.fork(ForkOptions.defaults("batch-42"));
    for (LoadReq req : requests) fork.submit(LOAD, req);
    fork.seal();
    List<Loaded> loaded = fork.join(Duration.ofSeconds(30)).requireAllSucceeded().results();
}
```

`LocalTaskEngines.local` internally assembles `LocalTaskBackendOps + LocalWorkerBackendOps + LocalCodec` — nothing else to wire.

### Full version (explicit backend assembly: Redis task backend + chosen worker backend)

```java
// Backend assembly is explicit: swapping backends touches only this block;
// the engine and business code stay identical.
var backend = new StandardEngineBackendFactory().of(
        new RedisTaskBackendOps(redisClient, codec),   // distributed task backend (sentinel connection)
        workerOps);                                    // Local/K8s/NoOp decided at assembly time

// worker node
TaskEngine worker = TaskEngines.of(backend, config, HandlerRegistry.of(LOAD), codec);
worker.start();

// producer node (does not consume): same submit/seal/join, only config.role differs
TaskEngine producer = TaskEngines.of(backend, producerConfig, HandlerRegistry.of(LOAD), codec);
Fork<Loaded> fork = producer.fork(ForkOptions.defaults("batch-42"));
// ... submit / seal / join are identical
```

Automatic chaining goes through the pipeline module (`docs/12`); the structured chained fork (`ctx.forkChild` linked derivation) is an extension item, not implemented in the first release — design notes are archived in `01` §3.6.

## 6. Documentation index

| Document | Contents |
|---|---|
| [docs/01-core-model.md](docs/01-core-model.md) | fork/join semantics, task model, state machines, SPI, runtime, API |
| [docs/02-local-adapter.md](docs/02-local-adapter.md) | local implementation: `LocalTaskBackendOps`, data structures, thread model, semantics, limits |
| [docs/03-distributed-adapter.md](docs/03-distributed-adapter.md) | Redis Streams implementation: `RedisTaskBackendOps` key layout, Lua `apply`, leases, join, failure recovery |
| [docs/04-testing-and-operations.md](docs/04-testing-and-operations.md) | test strategy, chaos testing, observability, deployment and security |
| [docs/08-atomicity-and-invariants.md](docs/08-atomicity-and-invariants.md) | atomicity boundaries, global invariants, non-atomic windows, open gaps |
| [docs/09-failure-and-compensation.md](docs/09-failure-and-compensation.md) | failure semantics, local cleanup, final-failure compensation, cancellation rollback |
| [docs/10-lifecycle.md](docs/10-lifecycle.md) | unified lifecycle hooks, execution order, monitoring and completion notification |
| [docs/11-jdbc-adapter.md](docs/11-jdbc-adapter.md) | JDBC adapter draft (next version): `JdbcTaskBackendOps`, schema, transactional atomicity, limits |
| [docs/12-pipeline-and-chain.md](docs/12-pipeline-and-chain.md) | optional pipeline module: stage chains, heterogeneous/same-type builders, atomic continuation, cross-service phase two |
| [docs/13-high-concurrency.md](docs/13-high-concurrency.md) | high concurrency: single fork lock, projected reads, version/guard, Redis load, chunking and benchmark gates |
| [docs/14-monitor.md](docs/14-monitor.md) | monitor backend: third aggregated BackendOps, event-store SPI, in-memory/JDBC implementations |
| [conformance/conformance-tests.md](conformance/conformance-tests.md) | test inventory: tested features × backends × cases, plus coverage gaps |
| [integration-tests/INTEGRATION-TESTS.md](integration-tests/INTEGRATION-TESTS.md) | real-cluster integration cases (K8s + Redis/K8s end-to-end, 32) and coverage gaps |

## 7. Non-goals

- exactly-once, distributed transactions;
- strong cross-queue ordering and fairness guarantees (priority lanes only affect claim order within one queue);
- a management UI/console (DLQ ships read-only CLI/API in the first release);
- structured links, fork attach/recovery, and the subscribe side of PER_TASK (all extension items; see `01` §3.6/§3.2).

## 8. Milestones

| Phase | Deliverable |
|---|---|
| M0 | Review and freeze this design |
| M1 | `core` + `local` implementation with a minimal unit-test loop |
| M2 | `redis` adapter + K8s worker backend + fault-injection/chaos tests |
| M3 | Spring starter, cross-cutting features (routing/lifecycle/outbox/read-only DLQ), examples |
| M4 | Testcontainers integration tests + conformance closeout, performance benchmarks, Beta |

### Implementation order (horizontal view)

The documents are layered by topic (module view) and are not rearranged; when starting work, read and build in the dependency order below — steps that cannot be inverted are marked in the "Gate" column:

| Phase | Read | Build | Gate |
|---|---|---|---|
| 0 Scaffolding | this file §4 | Maven multi-module skeleton, coordinates, Java/Spring baseline | naming and module baseline are decided (see §4) |
| 1 Core loop (M1) | `01` → `02` → `08` → `04` §1 | `core` (API/kernel/standard adapters/projected snapshots/guard) + `local` (incl. LocalWorker backend) + unit tests | interfaces are frozen in `01`; build to the spec |
| 2 Distributed (M2) | `03` → `13` §4–§6 → `01` §4.7 | `RedisTaskBackendOps` (Lua/Streams/delayed ZSET promotion) + `K8sWorkerBackendOps` + fingerprint meta (main producer writes) | guard strategy is validated by benchmarks; the interface comes first |
| 3 Cross-cutting | `10` (lifecycle/outbox), `09` (failure/DLQ), `01` §3.11 (routing) | codec, lifecycle hooks, outbox enqueue, read-only DLQ API, RoutedEngine dispatch/call, retire state | compensation/RoutedFork/JDBC are all decided for the next version and excluded here |
| 4 Closeout (M3/M4) | `04` §1.3/§2, `12` (optional) | starter, examples, benchmarks; pipeline module as needed; demo runs, Testcontainers and conformance close out in the `04` §1 order | performance gates in `13` §9 |

Review reading order (no coding): this file → `01` → `13` → `03` → `02` → `08` → `09`/`10` → `12` → `04` → `11`.
