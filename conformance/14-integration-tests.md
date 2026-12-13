# 14 - Test checklist (inventory of tested features)

> Records every feature and backend currently covered by the repository's automated tests, as a regression comparison table.
> The test-order decision is in `04` §1 (implementation + unit tests → demo verification → Testcontainers → conformance to close out).

## How to run

```bash
mvn test                                   # whole reactor (core/local/redis/k8s/codec/starter/demo)
mvn -pl task/task-redis -am test           # Redis integration only (needs local Docker)
mvn -pl conformance -am test -Dtest=FeatureIntegrationTest
```

- Redis-related tests use Testcontainers to pull `redis:7-alpine`, with a fixed mapped port `16379` and Ryuk disabled (local Docker port allocation is unstable); containers are started and stopped by the test classes themselves;
- the other modules' tests have no external dependencies (the K8s backend uses a fake JobApi and does not connect to a real cluster).

## Feature integration matrix (same scenarios × two backends)

Test class: `FeatureIntegrationTest` in the `conformance` module, parameterized enum `Backend { LOCAL, REDIS }`.
Each scenario runs once on each backend with identical assertions — this is currently the cross-backend consistency verification substituting for the TCK.

| # | Feature scenario | Assertion essentials | LOCAL | REDIS |
|---|---|---|---|---|
| IT-01 | submit → join all succeed | Results in submission order, ×2 results correct | ✓ | ✓ |
| IT-02 | Succeed after a retryable failure (retry) | attempts=2, second result correct (Redis goes through delayed promotion) | ✓ | ✓ |
| IT-03 | Fatal failure enters DLQ | failures=1, broker status deadLetters ≥ 1 | ✓ | ✓ |
| IT-04 | Cancel the whole fork while paused | state=CANCELLED, handler never executed | ✓ | ✓ |
| IT-05 | Priority claim order (low submitted first, high submitted later; single-slot serialization strictly asserts order in LocalBehaviorTest; this matrix asserts only that both complete) | Both complete | ✓ | ✓ |
| IT-06 | RoutedEngine across backends: big input routes to a Redis engine, small input falls back to a local engine; RouteDecision persisted in the Redis ledger (conformance module `RoutedIntegrationTest`, not part of the 5×2 matrix) | call results land on the correct targets; ledger record carries ruleId/targetQueue | ✓ (fallback) | ✓ (route target) |

The accompanying simple demo acceptance is in `LocalDemoTest` (numeric ×2 sum output) and is not part of this matrix.

## Inventory of existing tests (by module)

| Module | Test class | Count | Coverage |
|---|---|---|---|
| core | `LedgerPolicyTest` | 8 | Submit allocates sequence, sealed rejection, SKIP judgment, success settle, retry state and delayed copy, failure writes DLQ, empty-fork seal, succeed/fail plans carry AppendOutbox mutations |
| core | `RetryPolicyTest` | 5 | Exponential backoff and capping, attempt bounds, none/fixed, parameter validation |
| core | `EngineConfigTest` | 5 | Defaults, concurrency alias, EAGER combination validation, queue required |
| core | `HandlerRegistryTest` | 4 | Duplicate typeId rejection, unknown type, fingerprint stability (registration-order independent) and sensitivity (schema/codec/set) |
| core | `ModelValuesTest` | 8 | TaskId/ForkId/Envelope/Delivery/SnapshotProjection invariants, TaskError truncation |
| core | `ApiValuesTest` | 11 | Priority ordering, TaskOptions/ForkOptions/JoinOptions defaults, JoinResult/DrainResult, TaskRef/TaskType validation, CancellationToken |
| core | `RoutedEngineTest` | 10 | Fallback routing, first-match-wins, type filtering, ruleId handling, predicate exception wrapping, dispatch/call |
| core | `ChainValidationTest` | 7 | NextEdge mapper exclusivity, Stage defaults/decorate hooks, continuation expansion, LayerEntry forms |
| core | `SpiHelpersTest` | 7 | Completion factories, NoOpWorkerBackendOps, WorkerSpec/Info defensive copies, Subscription.NOOP |
| core | `LedgerPolicyEdgeTest` | 8 | planCreate/planStart decision matrix, settle/cancel/seal edge cases, terminal detection |
| core | `LifecycleChainTest` | 3 | Hook order (engine first / afterExecute reverse unwinding), terminal-state hook failure isolation, beforeExecute failure propagation |
| task-local | `LocalEngineTest` | 6 | Ordered results, retry success, fatal into failures, idempotent resubmission does not re-execute, call single result, cancel while paused does not execute |
| task-local | `LocalBehaviorTest` | 12 | Empty fork, submit after seal rejected, unknown type rejection, maxTasks rejection, NONE mode, priority claim order, FAIL_FAST fast return while the slow task is in flight, WAIT_ALL collects both failures, expired deadline does not execute, retention expiry EXPIRED, dual-engine fingerprint conflict startup failure |
| task-local | `WorkerPullBehaviorTest` | 4 | EAGER pre-pull, LAZY PERMANENT pull-on-demand with idle reuse, LAZY ONESHOT one task per slot then exit, explicit requestWorker bootstrap |
| task-local | `RoutedEngineTest` | 6 | Routing rule hit, fallback, explain does not submit, decision landed in the ledger (target-backend TaskRecord), duplicate ruleId rejection, predicate exception aborts submit |
| task-local | `DLQReadTest` | 1 | Dead letters readable via backend SPI and engine facade (envelope/error/deadAt, limit semantics) |
| task-local | `OutboxTest` | 5 | Handler enqueue delivered as notification task, onSuccess/onFailure hook enqueue, retry-attempt entries discarded (exactly-once at terminal) |
| task-local | `ChainedEngineTest` | 14 | Three-stage chain across three single-type engines via outbox continuation hooks (order→notify→audit, payload mapping per link), duplicate stage and unknown type rejection, fan-out edges, failure continuation, mapper-throws convergence (disabled: mapper exceptions swallowed by LifecycleChain) |
| task-local | `LocalCodecTest` | 5 | Serializable round trip (incl. unicode/null), non-serializable fallback byte, garbage/empty/null decode failure |
| task-local | `LocalTaskEnginesExtraTest` | 4 | Null config/registry/workerOps rejection, local() execution, producerOnly() construction |
| worker-local | `LocalWorkerBackendOpsTest` | 2 | spawn deduplication by idempotency key, list drains after stop-interruption (including list/stats mapping) |
| worker-local | `LocalWorkerBackendOpsExtraTest` | 4 | Null-idempotency distinct spawns, list filtering by queue/kind, stats per queue, stop-unknown no-op, drain+respawn |
| task-redis | `RedisEngineTest` | 4 | submit/join (Streams+Lua), retry delayed promotion (ZSET+HASH→stream), projection snapshot takes only the target task, fingerprint monotonic write rule |
| task-redis | `DLQRedisTest` | 1 | Dead letters readable from the DLQ stream (XRANGE decode of envelope/error/deadAt) |
| task-redis | `RedisBackendConfigExtraTest` | 6 | defaults()/builder equivalence, canonical-constructor null defaulting, full overrides |
| task-redis | `OutboxRedisTest` | 1 | Outbox entry persisted via Lua RPUSH in the succeed plan, relay delivers notification task, pending drains after mark-sent |
| codec-jackson | `JacksonCodecTest` | 3 | JSON/CBOR record round trip, bad-byte decode failure |
| codec-jackson | `JacksonCodecEdgeCasesTest` | 8 | Null/empty/nested/unicode values, BigDecimal extremes, wrong-type and malformed decode, Format content types |
| worker-k8s | `K8sConfigAndOpsExtraTest` | 6 | Config defaults/null-defaulting/immutability, jobNameOf sanitization+truncation, ABORT grace path, STOPPED mapping (fake JobApi) |
| worker-k8s | `K8sWorkerBackendOpsTest` | 3 | Job-per-worker idempotent spawn and build shape, exact stop by handle, list/stats state mapping (fake JobApi) |
| worker-k8s | `K8sRealClusterSmokeTest` | 1 | Real-cluster smoke (env-gated TASKENGINE_K8S_SMOKE=true): spawn/list/stats/stop against a live API server in a throwaway namespace |
| spring-boot-starter | `TaskEngineAutoConfigurationTest` | 1 | Context assembly yields an EngineManager bean, the orders engine is built and call works |
| spring-boot-starter | `TaskEnginePropertiesAndMetricsTest` | 4 | Properties defaults/setters, MetricsLifecycle counters, health DOWN on null engine |
| spring-boot-starter | `ActuatorObservabilityTest` | 3 | Health indicator UP with per-engine details, submitted/completed counters, DLQ gauges and dead-letter counters after failure |
| admin | `TaskEngineAdminEndpointExtraTest` | 6 | Unknown-engine null views, engines list, null-manager endpoint, auto-configuration with/without manager |
| admin | `TaskEngineAdminEndpointTest` | 3 | Read-only endpoint views (engines/deadLetters/fork) and auto-configuration registration |
| conformance | `LocalConformanceTest` / `RedisConformanceTest` (abstract suite in `AbstractEngineConformanceTest`) | 16 scenarios × 2 backends | TCK: submit/join order, retry, DLQ read, cancel-before-start, seal, unknown type, maxTasks, priority claim, deadline, idempotency, call, outbox cross-engine delivery, seal-vs-submit race, concurrent submit/complete churn, cancel-vs-running-handler race, lease-reclaim fencing |
| conformance | `LocalConformanceTest` (local-only additions) | 6 | Multi-waiter join consistency, join-after-timeout, AGGREGATE/PER_TASK modes, pause/resume, drain-of-inflight (queued work stays queued while paused), throwing lifecycle hook isolation |
| conformance | `FeatureIntegrationTest` / `RoutedIntegrationTest` | 5 + 3 | Moved from the demo module: cross-backend feature matrix (IT-01..IT-05 parameterized ×2) and RoutededEngine routing/decision persistence (IT-06) |
| conformance | `EngineBenchmarkSmokeTest` | 2 | EngineBenchmark class-load/final smoke (full benchmark runs via main) |
| conformance | `LocalRestartChaosTest` / `RedisRestartChaosTest` | 2 | Chaos: aborted local task redelivered after engine restart over the same store; queued Redis work survives container restart (AOF replay) |
| demo | `LocalDemoTest` | 1 | Minimal demo end-to-end output assertion (input sum) |
| demo | `OutboxDemoTest` | 1 | Outbox demo end-to-end |
| demo | `DemoAppsExtraTest` | 4 | Demo entry points: runDemo output/sum, outbox demo run, main-method presence on all three demo apps |
| demo | `ChainDemoTest` | 4 | Minimal chain demos: 1:1 single next, 1:N expansion on one engine, multi-engine main+notify fan-out (numeric pipelines, sum-checked) |

Total 218 test methods declared under `src/test` across modules (plus 16 abstract TCK scenarios in `AbstractEngineConformanceTest` run on both backends, and `FeatureIntegrationTest`'s 5 scenarios parameterized ×2 backends = 10 executions).

## Known uncovered areas (to be added, in planned order)

- **Conformance/TCK**: landed as the abstract suite above (16 scenarios × local/redis) plus the two chaos cases and 6 local-only additions; fault-injection depth (Sentinel failover timing, split-brain) remains open; known gaps pinned by tests: mapper exceptions swallowed in chain continuation hooks, drain pausing queued work, local direct-payload bypassing payload-size caps;
- **Real K8s cluster**: spawn/list/stop verified only for build and mapping with a fake, never connected to a real API server;
- **Chaos windows**: Redis primary-replica failover, network partition, reclaim timing after a worker is kill -9'd (`08` acceptance checklist §6);
- **Performance baseline**: throughput and join latency (the load-test threshold of `13` §9, including guard-strategy verification);
- New tests for next-version features will be scheduled with the features themselves (routing, outbox, DLQ consume/replay, PER_TASK signaling, etc.).

> Note (2026-12): integration tests formerly in the `demo` module (`FeatureIntegrationTest`, `RoutedIntegrationTest`) now live in `conformance`; this document moved from `docs/14-integration-tests.md` to `conformance/14-integration-tests.md` accordingly.
