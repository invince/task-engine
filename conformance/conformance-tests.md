# Conformance tests - integration checklist (spec → coverage)

> Organizes every integration-level test point required by the spec documents
> (`01`–`13`, excluding the draft JDBC design `11`) and marks the current
> coverage. Status: ✅ covered · 🟡 partial · ❌ not yet · 🚫 blocked / not in v2.0.
> Unit tests (core state machine, codec edges, config validation) are inventoried
> in the appendix; this document focuses on integration/contract/chaos points.

## How to run

```bash
mvn test                                                  # whole reactor (needs Docker for Redis/K8s-smoke modules)
mvn -pl conformance -am test -Dtest=LocalConformanceTest  # local TCK only
mvn -pl conformance -am test -Dtest=RedisConformanceTest  # Redis TCK (Testcontainers, redis:7-alpine, port 16379)
mvn -pl conformance -am test -Dtest=FeatureIntegrationTest # cross-backend feature matrix (IT-01..IT-06)
```

Totals (2026-12): **331 test methods declared under `src/test`**, plus **26 abstract
TCK scenarios** in `AbstractEngineConformanceTest` executed on both backends
(local + redis), plus 5 parameterized feature-matrix scenarios ×2 backends.

## 1. Core contract (TCK) — `docs/04` §1.1, `docs/08` §6, `docs/01` §7

Implemented as `AbstractEngineConformanceTest` (both backends) unless noted.

| # | Test point | Spec | Status | Where |
|---|---|---|---|---|
| C1 | Empty fork seals to DONE immediately | 08 A2/I5 | ✅ | TCK `emptyFork…` via seal/join |
| C2 | Single/batch submit-join, results in sequence order | 04, 08 I4 | ✅ | TCK `submitJoinReturnsResultsInSubmitOrder` |
| C3 | Multiple concurrent waiters, consistent results, no lost wakeup | 08 A15/I7 | ✅ | TCK `multipleWaitersGetConsistentResults` |
| C4 | Repeated join returns identical results | 01 §7 | ✅ | fencing test re-join, drain tests |
| C5 | Join again after timeout returns final results | 04 | ✅ local | `joinAfterTimeoutReturnsFinalResults` |
| C6 | Seal vs submit race: at most one side wins, no accepted task lost | 08 A2 | ✅ | TCK `sealRacingSubmitNeverLosesAcceptedTask` |
| C7 | Join right after submit never settles early (pending before visibility) | 08 A1/I6 | ✅ | C6 + churn C15 |
| C8 | ResultMode NONE / AGGREGATE / PER_TASK, per-task ids correct | 04 | ✅ | `LocalBehaviorTest` (NONE), TCK `aggregateAndPerTaskResultModes` |
| C9 | Retryable failure retried until success; delay promotion (zset→stream on Redis) | 08 A5/A11/A12 | ✅ | TCK `retryThenSuccess`, `RedisEngineTest#retryDelayPromotionOverRedis` |
| C10 | Retry exhaustion → dead letter | 04 | ✅ | TCK `retryExhaustionDeadLettersAfterMaxAttempts` (exactly maxAttempts executions, 1 DLQ) |
| C11 | Non-retryable (fatal) → DLQ readable via facade | 08 A13 | ✅ | TCK `fatalFailureIsDeadLetteredAndReadable`, `DLQReadTest`, `DLQRedisTest` |
| C12 | WAIT_ALL collects all failures; FAIL_FAST returns while slow task runs | 04 | ✅ local | `LocalBehaviorTest` |
| C13 | Cancel queued task: handler never executes | 04 | ✅ | TCK `cancelBeforeStartNeverExecutes` |
| C14 | Cancel vs running handler: late success discarded, no result, single terminal record | 08 §3/I3 | ✅ | TCK `cancelRacingRunningHandlerDiscardsLateSuccess` |
| C15 | Concurrent submit while workers complete: no lost/duplicated work, no surfaced conflicts | 08 A18 | ✅ | TCK `concurrentSubmitWhileWorkersCompleteNoLostOrDuplicate` |
| C16 | Parent-child link: parent settles only after child; child-failure policy; recursive cancel | 04, 08 A9/A10 | 🚫 | structured link deferred (`01` §3.6, `Fork.link` unsupported) |
| C17 | Pause stops claiming; resume completes queued work | 04 | ✅ | TCK `pauseStopsClaimingAndResumeCompletesWork` |
| C18 | Drain settles queued + delayed-retry + in-flight work; stops claiming afterwards | 04 §1.1/§3.2 | ✅ | TCK `drainCompletesQueuedAndDelayedRetryWork`, `drainWaitsForInFlightToSettle` |
| C19 | Graceful stop / awaitQuiescence; forced (abort) stop | 04 | ✅ | TCK `gracefulStopKeepsSettledResultsReadable`; forced abort+restart in `LocalRestartChaosTest`/`RedisRestartChaosTest` |
| C20 | Fencing: lease reclaimed by another worker, stale attempt's late result discarded, counted once | 04, 08 I3/A3, 03 §13 | ✅ | TCK `reclaimedLeaseStaleResultIsFencedOut` (with renewal paused via LocalFaults.pauseRenewal, reclaim happens at visibility scale ~1s; in-process renewer otherwise keeps the lease alive) |
| C21 | Poison: unknown typeId rejected at submit / dead-lettered at consume | 04 | ✅ | TCK `unknownTypeRejectedAtSubmit` |
| C22 | Poison: bad/corrupt payload does not block queue | 04/08 I10 | ✅ redis | `RedisConformanceTest#corruptPayloadDeadLetteredAndQueueNotBlocked` (raw corrupt stream entry → POISON DLQ, queue continues) |
| C23 | Poison: oversized payload rejected at submit; oversized result → fatal DLQ before ack | 08 §5.3, 04 §3.5 | ✅ local | `oversizedPayloadRejectedAtSubmitAndQueueNotBlocked`, `oversizedResultDeadLettersAndQueueNotBlocked` (local size estimation via `LocalCodec.encode`) |
| C24 | Registry fingerprint mismatch fails startup; monotonic meta writes | 01 §5.4 | ✅ | TCK/local `fingerprintMismatchFailsSecondEngineStart`, `RedisEngineTest#…Monotonic…` |
| C25 | Retention expiry: join returns EXPIRED, results not deleted early | 08 A16 | ✅ | `LocalBehaviorTest#retentionExpiryReturnsExpired`, `RedisConformanceTest#retentionExpiryReturnsExpired` (Redis via `:expired` tombstone) |
| C26 | Idempotent resubmit (same key) executes once | 08 §5.1 | ✅ | TCK `idempotentSubmitDedupesExecution` |
| C27 | maxTasks cap rejects overflow; deadline-passed task never executes | 08 A1, 01 §3.9 | ✅ | TCK `maxTasksRejectsOverflow`, `deadlinePassedSkipsExecutionAndFails` |
| C28 | Priority claim order honored | 01 §3.9 | ✅ | TCK + `LocalBehaviorTest` strict order |

## 2. Atomicity & invariants (integration-visible subset) — `docs/08` §1–§3

| # | Point | Status | Evidence |
|---|---|---|---|
| A1 | submit: pending++ and enqueue atomic (no visible-before-pending window) | ✅ | C6/C7/C15 (no early settle, no loss under race) |
| A2 | seal vs submit mutual exclusion; empty fork DONE | ✅ | C6 |
| A3/A4 | onStart fencing sole entry to execution; onSucceed writes result+counts atomically | ✅ | C20, C14 |
| A5/A11/A12 | retry: delayed copy before ack, pending unchanged, promotion exactly once | ✅ | C9 + `RedisConformanceTest#delayedPromotionExecutesExactlyOnceUnderRacingPromoters` (two racing promoter loops; exactly one promoted stream entry asserted at Redis level, delayed ZSET/HASH drained) |
| A6/A13 | onFail + DLQ write in same apply (no terminal-without-DLQ window) | ✅ | C11 on both backends |
| A7/A8 | single-task cancel; whole-fork cancel | ✅ / 🚫 link recursion | C13/C14; recursive part blocked by C16 |
| A15 | join subscribes before snapshot (no lost wakeup) | ✅ | C3 both backends |
| A16 | retention cleanup vs join read (no half-expired reads) | ✅ | C25 both backends |
| A17 | hooks run after terminal write, before ack; hook failure isolation | ✅ | `throwingLifecycleHookDoesNotChangeTerminalState` + `LifecycleChainTest` (unit) |
| A18 | apply version conflicts are internal: whole-plan retry, never surfaced to callers | ✅ | C15 both backends (bounded-retry budget raised to 100 with backoff) |
| I1–I10 | global invariants | ✅ mostly | asserted pointwise by C1–C28; cross-queue atomicity explicitly not promised (documented non-guarantee) |

## 3. Chaos / fault injection — `docs/04` §1.2, `docs/03` §13, `docs/08` §3

| # | Scenario | Expected | Status |
|---|---|---|---|
| F1 | Crash after `apply` (onSucceed), before ack → redelivery | onStart sees terminal → ack, no double count | ✅ `LocalFaultsTest#crashAfterExecuteRedeliveryDoesNotDoubleCount` (LocalFaults.crashAfterExecute) + `LocalRestartChaosTest` |
| F2 | Crash after delayed copy written, before ack | ≤1 extra execution, result recorded once | ✅ `LocalFaultsTest#crashAfterDelayedCopyWrittenExecutesAtMostOnceMore` |
| F3 | Worker GC/pause → lease reclaimed | original result fenced out | ✅ C20 (simulated by blocked handler + lease expiry) |
| F4 | Redis restart (AOF) | queued work survives, fork not lost | ✅ `RedisRestartChaosTest`, `queuedWorkSurvivesRedisRestart` |
| F5 | Redis failover / network partition / slow client | client retry, at-least-once, eventual settle | 🚫 deferred by decision (2026-12-16, `docs/03` §11): partition covered via CLIENT PAUSE (`redisPausePartitionEventuallyCompletes`, idempotent submit retry dedupes) + AOF/online restart chaos; true Sentinel failover test revisited when a multi-node deployment exists |
| F6 | Local fault hooks `LocalFaults.crashAfterExecute / dropNextAck / pauseRenewal / failLedgerWriteOnce` | per-hook assertions: no lost fork, no double accounting, eventual settle | ✅ implemented in `task-local` (`LocalFaults`), covered by `LocalFaultsTest` (incl. atomic ledger-write failure retry) |
| F7 | Clock skew | affects deadlines only, not ordering/exactly-once | ✅ TCK `clockSkewOnlyShiftsDeadlinesNotOrderOrAccounting` (both backends) |
| F8 | Concurrent submit/complete version-conflict storm | one apply wins, other re-reads and retries, no partial writes | ✅ C15 |
| F9 | Local JVM crash loses everything | documented positioning, not a bug | ✅ documented (`02` §6) |

## 4. Chain / pipeline acceptance — `docs/12` §14 (core chain; `pipeline` module itself is a skeleton)

| # | Scenario | Status |
|---|---|---|
| P1 | Single chain runs all stages, root settles exactly once | ✅ `ChainedEngineTest` (3-stage across engines) |
| P2 | Handler crashes after apply, before ack → next stage not re-dispatched | ✅ `ChainedEngineTest#crashAfterApplyBeforeAckDoesNotRedispatchNextStage` |
| P3 | Mapper throws → chain converges per failure policy, current stage dead-lettered | ✅ fixed (mapper failure = fatal stage failure via onOutboxSuccess propagation; `mapperThrowsConvergesViaFailureEdgeAndDeadLetters`) |
| P4 | Fan-out 0 / 1 / n | ✅ (empty expansion, single-next, 1:N tests) |
| P5 | Fan-out exceeding `maxFanOut` | ✅ `fanOutExceedingMaxFanOutFailsAsMapperFailureWithoutPartialDispatch` (no partial dispatch) |
| P6 | Whole-chain timeout; root cancel (incl. while running) | ✅ `wholeChainJoinTimeoutReportsPartialStageTrail`, `rootCancelWhileDownstreamRunningStopsNextStage` |
| P7 | Stage-internal retry does not re-advance cursor; late success from old attempt fenced | ✅ `stageRetryDoesNotDuplicateNextStageDispatch`, `stageLateSuccessAfterCrashAckLossIsFenced` |
| P8 | Integrated builder and pre-built Stage builders produce identical results | ✅ `integratedAndPrebuiltBuildersProduceIdenticalResults` |
| P9 | Cross-service mode: redelivered `TransitionEvent` executes once | 🚫 phase two (pipeline module skeleton) |

## 5. Lifecycle, outbox, compensation — `docs/09`, `docs/10`

| # | Point | Status |
|---|---|---|
| L1 | Hook order (engine→type, afterExecute unwind), beforeExecute failure fails task | ✅ `LifecycleChainTest` (unit) |
| L2 | Terminal hook failure isolation (notification hooks) | ✅ `LifecycleChainTest`, `throwingLifecycleHookDoesNotChangeTerminalState` |
| L3 | Outbox entries atomic with terminal plan; retry-attempt entries discarded, exactly-once at terminal | ✅ `OutboxTest`, TCK outbox case |
| L4 | Compensation-as-task dispatch on final failure (outbox-atomic via `onOutboxFailure`) | ✅ `compensationDispatchedOnFinalFailureExactlyOnce` |
| L5 | Compensation idempotent under duplicate delivery (business-state check + original-taskId key) | ✅ `compensationIdempotentUnderDuplicateDelivery` |
| L6 | Compensation failure → DLQ, no infinite recursion | ✅ `compensationFailureDeadLettersWithoutRecursion` |
| L7 | Rollback on cancellation (`09` §6) | ✅ `cancellationTriggersIdempotentRollback` (cooperative token → handler rollback, exactly once) |
| L8 | Batch-level compensation from parent catch (`09` §7) | ✅ `parentBatchFailureDispatchesIdempotentCompensation` (deterministic key + ledger guard) |
| L9 | `withCompensation` atomic API (`09` §5.2) | 🚫 pending design decision |

## 6. Routing, workers, platform

| # | Point | Status |
|---|---|---|
| R1 | RoutedEngine: rule hit, fallback, explain-without-submit, decision persisted (Redis ledger), duplicate ruleId, predicate exception aborts submit, routed fork (per-submit routing, seal/cancel fan-out, global maxTasks, merged join across backends) | ✅ IT-06 + `RoutedEngineTest` (core & task-local) + `RoutedIntegrationTest#routedForkMerges…` (local+Redis) |
| R2 | Worker spawn modes: EAGER pre-pull, LAZY PERMANENT reuse, LAZY ONESHOT per-task exit, explicit `requestWorker` bootstrap | ✅ `WorkerPullBehaviorTest` |
| R3 | Spring Boot autoconfiguration assembles manager/engine and executes calls | ✅ `TaskEngineAutoConfigurationTest` |
| R4 | Actuator health/metrics (submitted/completed/retried/DLQ counters & gauges) | ✅ `ActuatorObservabilityTest`, `TaskEnginePropertiesAndMetricsTest` |
| R5 | Admin endpoint read views + auto-configuration (present/absent manager) | ✅ `TaskEngineAdminEndpointTest`, `…ExtraTest` |
| R6 | Real HTTP exposure of actuator endpoints end-to-end | 🟡 endpoint logic tested without a web server |
| R7 | Codec: JSON/CBOR round trips, unicode/nested/edge values, malformed/wrong-type decode | ✅ `JacksonCodecTest`, `JacksonCodecEdgeCasesTest` |
| R8 | K8s worker backend with fake JobApi (spawn shape, exact stop, list/stats) | ✅ `K8sWorkerBackendOpsTest`, `K8sConfigAndOpsExtraTest` |
| R9 | Real K8s cluster spawn/list/stop + spec/idempotency/state mapping | ✅ `K8sRealClusterSmokeTest` + `K8sRealClusterIntegrationTest` (env-gated, skipped by default); inventory in `../integration-tests/INTEGRATION-TESTS.md` |

## 7. Performance baseline — `docs/04` §1.3, `docs/13` §9

| # | Point | Status |
|---|---|---|
| B1 | Benchmark harness (submit/join throughput vs concurrency, fork sizes 1k/10k) | ✅ `EngineBenchmark` (manual main; smoke test only in CI) |
| B2 | Large-fork completion at scale | ✅ decided: local 20k-fork completion stays a CI test (`largeForkCompletesAtScale`, ~13s); 100k is benchmark-only by decision (too slow/heavy to gate per CI run) |
| B3 | Redis round-trips per task (claim+start+finish+ack target) | ✅ `RedisCommandAccountingTest` asserts per-task command totals via `INFO commandstats` (c1 <70, c4 <90) and that c4 join does not wait for PEL reclaim (<5s) |
| B4 | Payload-size impact on throughput; join wakeup latency (pub/sub vs poll) | ✅ numbers recorded in `13` §9 (payload 16B/1KB/64KB; join latency poll-bound at 5ms vs 50ms poll). Join uses polling only — wiring the ledger `SignalBus` into join is an open improvement |
| B5 | Regression thresholds (incl. known Redis concurrency≥4 join degradation from `13` §9) | ✅ tightened after root cause: `EnginePerfGateTest` Redis conc4/500 <8s (was <90s), local 10k <12s. Degradation root-caused to a GRACEFUL-stop interrupt aborting in-flight Redis I/O (fixed) |

## 8. Blocked / not in v2.0

| Item | Reason |
|---|---|
| JDBC adapter test suite | `docs/11` is a draft; no implementation |
| `pipeline` module behaviors beyond core chain | skeleton package only |
| Structured child-fork `link` (C16) | extension deferred (`01` §3.6) |
| PER_TASK subscribe side (`submitTracked`) | deferred (`UnsupportedOperationException`) |
| DLQ replay/discard operations | ✅ implemented (`04` §3.4 semantics: fresh fork/task, attempt cleared, deadline recomputed over the original window, idempotency key `dlq-replay:<taskId>`; discards kept for audit) |
| `withCompensation` atomic API (L9) | pending decision (`09` §5.2/§10) |
| Cross-service pipeline mode (P9) | phase two (`12` §10) |

## Appendix: test inventory by module (declared `src/test` methods)

| Module | Classes (count) |
|---|---|
| core (85) | `LedgerPolicyTest` 8 · `LedgerPolicyEdgeTest` 8 · `RetryPolicyTest` 5 · `EngineConfigTest` 5 · `HandlerRegistryTest` 4 · `LifecycleChainTest` 3 · `ModelValuesTest` 8 · `ApiValuesTest` 11 · `RoutedEngineTest` 15 · `ChainValidationTest` 7 · `SpiHelpersTest` 7 |
| task-local (73) | `LocalEngineTest` 6 · `LocalBehaviorTest` 12 · `WorkerPullBehaviorTest` 4 · `RoutedEngineTest` 6 · `DLQReadTest` 1 · `OutboxTest` 10 · `ChainedEngineTest` 21 · `LocalCodecTest` 5 · `LocalTaskEnginesExtraTest` 3 · `LocalFaultsTest` 4 (incl. compensation/cancel-rollback/batch-compensation and chain P5–P8 cases) |
| task-redis (21) | `RedisEngineTest` 4 · `DLQRedisTest` 1 · `OutboxRedisTest` 1 · `RedisBackendConfigExtraTest` 6 · `RedisStartupWarningsTest` 3 · `RedisOpsUnitTest` 5 |
| worker-local (7) | `LocalWorkerBackendOpsTest` 3 · `LocalWorkerBackendOpsExtraTest` 4 |
| worker-k8s (14) | `K8sWorkerBackendOpsTest` 3 · `K8sConfigAndOpsExtraTest` 6 · `K8sTemplateAndRestartTest` 4 (fake-API unit tests; real-cluster tests moved to integration-tests) |
| integration-tests (32, env-gated) | `K8sRealClusterSmokeTest` 1 + `K8sRealClusterIntegrationTest` 24 + `RedisK8sIntegrationTest` 7 (Redis+K8s end-to-end) |
| codec-jackson (11) | `JacksonCodecTest` 3 · `JacksonCodecEdgeCasesTest` 8 |
| spring-boot-starter (20) | `TaskEngineAutoConfigurationTest` 1 · `ActuatorObservabilityTest` 3 · `TaskEnginePropertiesAndMetricsTest` 4 · `TaskEngineK8sWorkerAssemblyTest` 4 · `OpenTelemetryLifecycleTest` 5 · `ActuatorHttpEndToEndTest` 2 · `TaskEngineRedisAssemblyTest` 1 |
| admin (21) | `TaskEngineAdminEndpointTest` 3 · `TaskEngineAdminEndpointExtraTest` 6 · `TaskEngineAdminMutationsEndpointTest` 4 · `TaskEngineAdminMonitorViewTest` 5 · `AuditIdentityTest` 3 |
| conformance (declared 31 + abstract 26×2) | `FeatureIntegrationTest` 6 (5 ×2 backends + join wake-up) · `RoutedIntegrationTest` 5 · `LocalConformanceTest` 3 local-only (oversized payload/result, 20k-fork) · `RedisConformanceTest` 6 (two-node fencing ×2, poison, retention, CLIENT-PAUSE partition, promotion exactly-once) · `LocalRestartChaosTest` 1 · `RedisRestartChaosTest` 2 · `EngineBenchmarkSmokeTest` 2 · `MonitorIntegrationTest` 2 · `WorkerReconcileIntegrationTest` 1 · `ChainOutboxDualBackendIntegrationTest` 6 · `EnginePerfGateTest` 2 · `RedisCommandAccountingTest` 1 |
| monitor-local (2) | `InMemoryMonitorTest` 2 |
| monitor-jdbc (1) | `JdbcMonitorTest` 1 (H2) |
| demo (11) | `LocalDemoTest` 1 · `ChainDemoTest` 4 · `OutboxDemoTest` 1 · `DemoAppsExtraTest` 4 |
| pipeline (1) | `PackageSmokeTest` 1 |

> History: the feature-matrix/chaos/chain tests lived in `demo` until 2026-12 and
> were moved to `conformance` together with this document.
