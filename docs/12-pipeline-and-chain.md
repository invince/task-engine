# 12 - Pipeline / chained stages (optional module)

> Positioning: `task-engine-pipeline` is an optional module layered on core, not a new pool type.
> What it solves is not "how data turns from A into B" (that is the business mapper's job), but
> **after the previous stage's terminal state is persisted, who automatically dispatches the next stage, who owns the root join, and who is charged for a failure**.

> **Implementation status**: a minimal subset has landed in core as `chain.ChainedEngine` + `chain.Stage.decorate` (stage→engine map for entry dispatch; continuation recorded via the outbox terminal hook and delivered by the source engine relay to the bound target engine). Fan-out is supported by composing continuations on one stage (a main-chain edge plus side-effect notify edges, each bound per type at assembly from the stage's edge list), and by one-to-many mapping (edge mapper returning an Iterable expands the stage result into one next-stage task per element; empty/null = no continuation; a non-Iterable result is the 1:1 case; `NextEdge.onFailure` adds a dead-letter compensation edge). Cascade join/cancel are implemented in-JVM (`ChainedEngine topology + Chain execution handles (start/join/gather/cancel)`: chain id propagates through continuation entries, stage forks are recorded via the delivery listener, join waits stage by stage, cancel purges pending entries then cancels recorded forks). A `ChainedEngine` can itself serve as a stage engine in a parent chain (it implements `TaskEngine` with a composite cross-stage fork), which scopes continuation subtrees — e.g. only one branch continues deeper. An integrated declaration path also exists, layered by builder calls: `stage(config, type)` declares the head, `stage(config, type, fromPrevious)` adds a single next layer, and `stage(List<LayerEntry>)` adds a parallel layer (each `LayerEntry` = config + type + incoming mapper from the previous layer) — the builder decorates types, creates engines via a supplied `EngineFactory`, and binds edges at build time, so users never pre-create engines or bind targets by hand on this path. Stages are declared unifiedly as `Stage{engine, type, nextEdges}` with `NextEdge{target, nextType, mapper}` (main-chain edge vs side-effect notify edge in one graph; mapper Iterable result expands 1:N); `Stage.decorate(...)` builds the decorated type from the same edge list, and `ChainedEngine` binds/validates edges at assembly. Layer entries can also be pre-built engines (`LayerEntry.prebuilt(engine, mapper)`, type derived from the engine) — including a nested `ChainedEngine` as a whole parallel branch. The full pipeline module below (Stage records, backend-persisted chain registry for cross-process join, failure attribution semantics) remains optional/future.

## 1. When to use it

Suitable for:

- one piece of data flowing through multiple stages in a fixed order;
- each step having its own queue, its own worker concurrency, possibly in a different service;
- not wanting the orchestrator handler to synchronously `join` the next stage and occupy a worker slot;
- needing visibility into whole-chain progress, failure attribution, timeout, and cancellation.

Not suitable for:

- a whole-batch barrier (handle B only after all A complete): use the three-fork approach, see
  Q2 approach one;
- each piece of data can simply be chained manually with `call` inside the handler: this module adds little value;
- needing cross-chain fan-in (multiple upstreams converging into one downstream): linear chains do not support it, see §11.

## 2. Core objects

```java
public record Stage<I, O>(
        String id,                 // unique within the pipeline, e.g. "enrich"
        String queue,              // target engine/queue
        TaskType<I, O> type
) {}

public record StageIO<I, O>(
        I input,
        O output,
        ChainContext ctx
) {}

public interface Transition<I, O, N> {
    /** Returns 0..n next-stage inputs: empty = filter, multiple = fan out, single = pass through in order. */
    List<N> map(StageIO<I, O> io);
}

public record ChainContext(
        String pipelineId,
        String chainId,            // = root chain fork id
        String stageId,
        int stageIndex,
        TaskId taskId,
        int attempt,
        String parentTaskId,       // points to the upstream task when fanning out
        Instant deadline,          // may be null
        Map<String, String> attributes
) {}
```

Key concepts:

- **Chain fork**: one fork per chain instance. It is `SEALED` from creation,
  accepts no external submits; pending always means "the number of in-flight stage tasks".
  When the last terminal task is persisted, pending reaches zero and the fork settles.
- **Stage task**: an ordinary task in the chain fork, `taskId = <stageId>#<branchSeq>`,
  delivered to the target stage's queue via the envelope's `queue`.
- **Transition**: the conversion function after a stage succeeds, executed when the ledger policy computes the plan.
  It must be deterministic and pure (no I/O); an exception is handled as a fatal failure of that task.

## 3. Runtime model (same-storage mode)

Premise: all stages' queues share the same `TaskBackendOps` physical storage
(the same Redis instance / JDBC database / single JVM). Queues may be different logical queues, different
consumer groups, and different concurrency, but must be atomically coverable by a single `apply(plan)`.

```text
start(chain)
  -> CreateFork(SEALED, pending=1) + SetTask(stage0 QUEUED) + Enqueue(stage0)
stage_i succeeded
  -> decode(O)
  -> Transition.map(StageIO) yields 0..n next-stage inputs
  -> one apply(plan) persists them atomically (see §4)
stage_i failed/retrying
  -> same as an ordinary task: retry does not reduce pending; only a terminal state does
last stage succeeded
  -> AppendResult(final) + pending-- == 0 -> DONE
```

A single item's fork always has exactly one root, and the root `join` waits for the whole chain rather than one stage.
When fanning out, multiple same-level stage tasks appear within the same fork, and the fork settles only after all branches reach a terminal state.

## 4. Atomic continuation

The plan for a stage success is a single `TransitionPlan` (the target fork is the chain fork):

```text
SetTask(current, SUCCEEDED, attempt)
[AppendResult(finalOutput)]                 // only the last stage
SetTask(next#1, QUEUED, branchSeq=...)      // one entry per fan-out task
Enqueue(next#1 envelope)
SetTask(next#2, QUEUED) + Enqueue(next#2)
...
UpdateFork(succeeded+1, pending += (n - 1))  // n = fan-out count
[UpdateFork(DONE, settledAt)]                // may settle when n == 0
```

Guarantees obtained thereby:

- the current task's terminal state, next-stage enqueue, pending change, and settle decision are in the same atomic unit;
- the worker does not ack before `apply` succeeds; after a lost ack, redelivery is recognized by `onStart` fencing
  as already terminal and acked directly, without re-dispatching the next stage;
- on a version conflict the whole plan rolls back, the worker does not ack, and after redelivery the handler + mapper re-execute.
  Therefore **both the handler and the mapper must be idempotent and deterministic**.

## 5. Start and handle

```java
PipelineRuntime runtime = PipelineRuntime.builder()
        .backend(sharedOps)                 // all stage queues share the same storage
        .engine("orders-load", loadEngine)
        .engine("orders-enrich", enrichEngine)
        .engine("orders-persist", persistEngine)
        .build();

PipelineHandle<Receipt> handle = pipeline.start(runtime, new OrderIn(...),
        StartOptions.timeout(Duration.ofMinutes(10)));

ChainResult<Receipt> result = handle.join(Duration.ofMinutes(5));
handle.cancel();
ChainStatus status = handle.status();
```

`start` does only three things: validate the pipeline definition fingerprint, create the chain fork, and deliver the first-stage task.
It executes no stage handler on the caller's thread.

`ChainResult` contains at least: the final output list (multiple entries when fanning out, written in completion order,
sorted by sequence at join time), the final failure list per stage, the whole-chain status
(`RUNNING | COMPLETED | COMPLETED_WITH_FAILURES | CANCELLED | TIMED_OUT`),
deadline and elapsed time.

## 6. Heterogeneous builder (fully typed version)

Each stage's input/output types all differ, converted between stages by `Transition`:

```java
Stage<LoadReq, Loaded> load = Stage.of("load", "orders-load", LOAD);
Stage<EnrichReq, Enriched> enrich = Stage.of("enrich", "orders-enrich", ENRICH);
Stage<PersistReq, Persisted> persist = Stage.of("persist", "orders-persist", PERSIST);

Pipeline<LoadReq, Persisted> pipeline = Pipelines.start(load)
        .then(enrich, io -> List.of(new EnrichReq(io.input(), io.output())))
        .thenMany(persist, io -> io.output().items().stream()
                .map(item -> new PersistReq(io.ctx().chainId(), item))
                .toList())
        .build("order.pipeline");
```

- `then`: single-input conversion, `Transition` returns exactly 1 item (may be wrapped in `List.of` internally);
- `thenMany`: returns `0..n` items, 0 items means this branch terminates at the current stage;
- the builder tracks each stage's `I/O` types at compile time, and at runtime uses the registry's
  codec types for startup validation.

## 7. Same-type simplified builder

When a chain's intermediate state has basically the same shape at every stage, thread a user-defined `S` through:

```java
ChainPipeline<OrderIn, OrderState, Receipt> chain =
        Chains.<OrderIn, OrderState, Receipt>builder("order.chain")
                .first(Stage.of("load", "orders-load", LOAD))        // OrderIn -> OrderState
                .stage(Stage.of("enrich", "orders-enrich", ENRICH)) // OrderState -> OrderState
                .stage(Stage.of("persist", "orders-persist", PERSIST))
                .last(Stage.of("finalize", "orders-final", FINALIZE)) // OrderState -> Receipt
                .build();
```

Semantics:

- the first stage produces `S`, intermediate stages take and produce `S`, and the last stage produces the business final output `O`;
- inter-stage conversion is the identity mapping: the previous stage's encoded bytes are used directly as the next stage's input;
- this is a specialization of the heterogeneous model, not another runtime;
- `S` is a type **private to this pipeline**, not a framework-public Result.

Requirements on `S`:

- must be an immutable object (record preferred); a stage returns a new instance and does not mutate in place;
  in local `DirectPayload` mode, in-place mutation pollutes retries and replays;
- hold only fields the downstream needs; do not stuff in log objects, temporary handles, or unrelated parameters;
- across services, `S` is a chain-link protocol and must evolve by version (see §10).

## 8. Failure, retry, cancel, and timeout

| Situation | Semantics |
|---|---|
| Stage handler retryable exception | Retried within the current stage; the chain cursor does not advance, pending unchanged |
| Stage handler fatal / retries exhausted | This branch terminates, written to DLQ; other same-level branches continue |
| Mapper throws | Treated as a fatal failure of the current task: the next stage is not dispatched, written to DLQ (counted as a conversion failure) |
| Fan-out returns 0 items | This branch ends naturally; if it is the last in-flight branch, the whole chain settles |
| Root `cancel()` | Chain fork set CANCELLED: queued stage tasks are skipped at claim time, running ones are interrupted best-effort; a late success is discarded by fencing and **the next stage is not dispatched** |
| Deadline expires | Remaining time is inherited along the chain; each stage's timeout takes `min(stageTimeout, remaining)` |

The default stage-failure policy is `FAIL_BRANCH`: terminate only the failing branch. When "one stage failure cancels the whole chain" is needed,
use `FailurePolicy.FAIL_CHAIN`, cancelling the fork's other queued tasks in the same terminal-state plan.

## 9. Fan-out, backpressure, and quotas

- The fan-out count is limited by `maxFanOut`; exceeding it is handled as a mapper failure;
- the total task count of the whole chain is constrained by the chain fork's `maxTasks`, judged in the enqueue plan;
- each stage's queue is independent, with no global backpressure propagation between stages: when upstream is fast and downstream is slow,
  the backlog lands in the downstream queue — precisely why this module exists;
- if fan-out produces many branches and a whole-batch barrier is required, prefer approach one (a batch fork per stage); do not force it with this module.

## 10. Cross-service mode (phase two)

Same-storage mode requires all stages to share one `TaskBackendOps`. Across services (different storage):

```text
last stage of service A succeeded
  -> within the same apply, additionally Enqueue a local relay task (OutboxTask<I,O>)
  -> relay sends the TransitionEvent to service B at-least-once
  -> after deduplicating by transitionId, service B creates the next chain-fork segment locally and continues execution
  -> the final completion event is sent back to the initiator, updating the root handle status
```

- the terminal state and outbox task on each side of the boundary are atomic within the initiator's storage; there is no strong consistency across systems;
- `transitionId = chainId + fromTaskId + version`, consumers are idempotent by it;
- the root `join` in cross-service mode is eventually consistent: status is synchronized via completion events, not a strong-consistency read;
- a local segment still uses the same-storage atomic continuation of §3.

Implement only when phase two actually needs it; the interface (`PipelineHandle`) stays unchanged.

## 11. Unsupported scenarios

- Cross-chain fan-in (multiple chains converging and then continuing): needs an additional join/barrier composition layer;
- Loops and dynamic graph changes: the pipeline definition is immutable; changes go through a new-version `pipelineId`;
- A batch barrier nested inside a stage: that is the stage handler's own business, not part of the pipeline definition;
- Exactly-once: handler, mapper, and transition-event consumers are all designed for at-least-once.

## 12. Observability and security

- Metrics are split at least by `pipelineId`/`stageId`: start count, completion count, failure count,
  per-stage latency, fan-out count, conversion failure count;
- log MDC carries `chainId/stageId/taskId`; chain troubleshooting relies on `status()`'s stage trail;
- the mapper is local code, within the trusted boundary; never execute untrusted external data as code;
- `ChainContext.attributes` propagates only explicitly allow-listed headers (trace/tenant),
  and does not pass through request headers and secrets by default;
- each stage's payload/result size limits match those of ordinary tasks.

## 14. Acceptance tests (conformance)

- A single chain runs through all stages smoothly, the final output is correct, and the root fork settles exactly once;
- the handler crashes after `apply`, before ack: redelivery does not re-dispatch the next stage;
- the mapper throws: the whole chain converges per the failure policy, DLQ contains the current stage's output;
- fan-out 0/1/n, exceeding `maxFanOut`, whole-chain timeout, root cancel (including cancel while running);
- retry within a stage does not repeatedly advance the cursor; a late success from an old attempt is fenced;
- the same-type builder and the heterogeneous builder run the same chains with identical results;
- in cross-service mode, redelivering the same `TransitionEvent` executes only once.

## 15. Open decisions

- whether the pipeline definition needs declarative registration (config string → type mapping) or only a code builder;
- whether batch start (multiple chains under one overall handle) needs a parent fork for a unified join;
- whether intermediate outputs need auditable retention (not stored by default; DLQ and metrics are the fallback).
