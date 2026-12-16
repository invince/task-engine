# Conformance tests - 集成测试清单（spec → 覆盖）

> 按 spec 文档（`01`–`13`，不含 JDBC 草案 `11`）逐项列出集成层测试点并标注覆盖状态。状态：✅ 已覆盖 · 🟡 部分 · ❌ 未做 · 🚫 阻塞/不在 v2.0。单测仅在附录盘点，本文聚焦集成/契约/混沌点。

## 运行方式

```bash
mvn test                                                  # 整 reactor（Redis/K8s 模块需要 Docker）
mvn -pl conformance -am test -Dtest=LocalConformanceTest  # 只跑 local TCK
mvn -pl conformance -am test -Dtest=RedisConformanceTest  # Redis TCK（Testcontainers，redis:7-alpine，端口 16379）
mvn -pl conformance -am test -Dtest=FeatureIntegrationTest # 跨后端 feature 矩阵（IT-01..IT-06）
```

总计（2026-12）：**`src/test` 下声明 331 个测试方法**，另有 **26 个抽象 TCK 场景**在 `AbstractEngineConformanceTest` 中双后端（local+redis）执行，feature 矩阵 5 场景参数化 ×2 后端。

## 1. 核心契约（TCK）— `docs/04` §1.1、`docs/08` §6、`docs/01` §7

未注明的均在 `AbstractEngineConformanceTest` 中实现（双后端）。

| # | 测试点 | Spec | 状态 | 位置 |
|---|---|---|---|---|
| C1 | 空 fork seal 后立即 DONE | 08 A2/I5 | ✅ | TCK seal/join |
| C2 | 单任务/批量 submit-join，结果按 sequence 排序 | 04、08 I4 | ✅ | TCK `submitJoinReturnsResultsInSubmitOrder` |
| C3 | 多 waiter 并发 join，结果一致、无丢唤醒 | 08 A15/I7 | ✅ | TCK `multipleWaitersGetConsistentResults`（Abstract 双后端） |
| C4 | 重复 join 结果不变 | 01 §7 | ✅ | fencing 重 join、drain 测试 |
| C5 | 超时后再次 join 拿到最终结果 | 04 | ✅ local | `joinAfterTimeoutReturnsFinalResults` |
| C6 | seal 与 submit 竞态：至多一方赢、已接受任务不丢 | 08 A2 | ✅ | TCK `sealRacingSubmitNeverLosesAcceptedTask` |
| C7 | submit 后立即 join 不提前 settle（pending 先于可见） | 08 A1/I6 | ✅ | C6 + churn C15 |
| C8 | ResultMode NONE/AGGREGATE/PER_TASK 与 taskId 对应 | 04 | ✅ local · 🟡 redis | `LocalBehaviorTest`（NONE）、`aggregateAndPerTaskResultModes` |
| C9 | 可重试失败重试至成功；延迟副本提升（Redis zset→stream） | 08 A5/A11/A12 | ✅ | TCK `retryThenSuccess`、`RedisEngineTest#retryDelayPromotionOverRedis` |
| C10 | 重试耗尽进 DLQ | 04 | ✅ | TCK `retryExhaustionDeadLettersAfterMaxAttempts` |
| C11 | fatal 失败进 DLQ 且门面可读 | 08 A13 | ✅ | TCK、`DLQReadTest`、`DLQRedisTest` |
| C12 | WAIT_ALL 收齐失败；FAIL_FAST 慢任务在途即返回 | 04 | ✅ local | `LocalBehaviorTest` |
| C13 | cancel 排队中任务：handler 从不执行 | 04 | ✅ | TCK `cancelBeforeStartNeverExecutes` |
| C14 | cancel 与运行中 handler 竞态：迟到成功丢弃、只记一次终态 | 08 §3/I3 | ✅ | TCK `cancelRacingRunningHandlerDiscardsLateSuccess` |
| C15 | 并发 submit 与 worker 完成 churn：不丢不重、冲突不外抛 | 08 A18 | ✅ | TCK `concurrentSubmitWhileWorkersCompleteNoLostOrDuplicate` |
| C16 | 父子 link：父在子完成后 settle、子败策略、递归 cancel | 04、08 A9/A10 | 🚫 | 结构化 link 延后（`01` §3.6，`Fork.link` 未支持） |
| C17 | pause 不再 claim；resume 后队列完成 | 04 | ✅ | TCK `pauseStopsClaimingAndResumeCompletesWork` |
| C18 | drain 清空 queued+延迟重试+在途，之后停止 claim | 04 §1.1/§3.2 | ✅ | TCK `drainCompletes…`、`drainWaitsForInFlightToSettle` |
| C19 | graceful stop / awaitQuiescence；forced abort stop | 04 | ✅ | TCK graceful + chaos 重启用例 |
| C20 | fencing：lease 被他人回收、旧 attempt 迟到结果被丢弃且只计数一次 | 04、08 I3/A3、03 §13 | ✅ | TCK `reclaimedLeaseStaleResultIsFencedOut`（注：用 `LocalFaults.pauseRenewal` 暂停续租时回收在 visibility 尺度 ~1s 触发；进程内 renewer 不停则 lease 一直续活） |
| C21 | poison：未知 typeId 提交拒 / 消费进 DLQ | 04 | ✅ | TCK `unknownTypeRejectedAtSubmit` |
| C22 | poison：坏 payload 不阻塞队列 | 04/08 I10 | ✅ redis | `RedisConformanceTest#corruptPayloadDeadLetteredAndQueueNotBlocked` |
| C23 | poison：超大 payload 提交拒；超大 result 在 ack 前 fatal 进 DLQ | 08 §5.3、04 §3.5 | ✅ local | `oversizedPayload…`、`oversizedResult…`（local 经 `LocalCodec.encode` 估算长度） |
| C24 | registry 指纹不一致启动失败；元信息单调写 | 01 §5.4 | ✅ | fingerprint 相关用例 |
| C25 | retention 过期后 join 返回 EXPIRED、结果不提前删 | 08 A16 | ✅ | local + redis 双后端（Redis 经 `:expired` tombstone） |
| C26 | 同幂等键重提交只执行一次 | 08 §5.1 | ✅ | TCK `idempotentSubmitDedupesExecution` |
| C27 | maxTasks 拒绝溢出；过期 deadline 不执行 | 08 A1、01 §3.9 | ✅ | TCK 对应用例 |
| C28 | 优先级 claim 序 | 01 §3.9 | ✅ | TCK + `LocalBehaviorTest` 严格序断言 |

## 2. 原子性与不变量（集成可见子集）— `docs/08` §1–§3

| # | 点 | 状态 | 证据 |
|---|---|---|---|
| A1 | submit：pending++ 与入队原子（无先可见后计数窗口） | ✅ | C6/C7/C15 |
| A2 | seal 与 submit 互斥；空 fork 直接 DONE | ✅ | C6 |
| A3/A4 | onStart 是执行唯一入口；onSucceed 结果+计数原子 | ✅ | C20、C14 |
| A5/A11/A12 | retry：延迟副本先落、pending 不减、提升恰一次 | ✅ | C9 + `RedisConformanceTest#delayedPromotionExecutesExactlyOnceUnderRacingPromoters`（双 promoter 竞速下、Redis 层直接断言恰一条提升条目、ZSET/HASH 排空） |
| A6/A13 | onFail 与 DLQ 同 apply（无终态无 DLQ 窗口） | ✅ | C11 双后端 |
| A7/A8 | 单任务 cancel；整 fork cancel | ✅ / 🚫 递归部分 | C13/C14；递归部分阻塞于 C16 |
| A15 | join 先订阅后读快照（不丢唤醒） | 🟡 | C3 local |
| A16 | retention 清理与 join 读不交错出半过期结果 | 🟡 | C25 local |
| A17 | hook 在终态后、ack 前；失败隔离 | ✅ | hook 隔离集成 + `LifecycleChainTest` 单测 |
| A18 | version 冲突内部消化：整 plan 重试、不外抛 | ✅ | C15 双后端（重试预算已提至 100 次退避） |
| I1–I10 | 全局不变量 | ✅ 多数 | C1–C28 逐点断言；跨队列原子性明确不承诺（文档非保证项） |

## 3. 混沌 / 故障注入 — `docs/04` §1.2、`docs/03` §13、`docs/08` §3

| # | 场景 | 预期 | 状态 |
|---|---|---|---|
| F1 | onSucceed 落账后、ack 前崩溃 → 重投递 | onStart 见终态直接 ack，不重复计数 | ✅ `LocalFaultsTest#crashAfterExecuteRedeliveryDoesNotDoubleCount`（LocalFaults.crashAfterExecute）+ `LocalRestartChaosTest` |
| F2 | 延迟副本落盘后、ack 前崩溃 | 至多多执行一次、结果只记一次 | ✅ `LocalFaultsTest#crashAfterDelayedCopyWrittenExecutesAtMostOnceMore` |
| F3 | worker 长 GC/pause → lease 被回收 | 原结果被 fencing 丢弃 | ✅ C20（阻塞 handler + lease 过期模拟） |
| F4 | Redis 重启（AOF）：冷启动队列存活 + 在线运行中重启恢复 | 队列存活、fork 不丢；同 engine 无需重启即恢复消费延迟重试与新任务 | ✅ `RedisRestartChaosTest`（冷启动 + 在线恢复两例） |
| F5 | Redis failover / 网络分区 / 慢客户端 | 客户端重试、at-least-once、最终 settle | 🚫 延期定案（2026-12-16，`docs/03` §11）：分区已由 CLIENT PAUSE + AOF/在线重启混沌覆盖；真哨兵切换测试待多节点部署出现后再议 |
| F6 | 本地故障钩子 `LocalFaults.crashAfterExecute/dropNextAck/pauseRenewal/failLedgerWriteOnce` | 每钩子断言：不丢 fork、不重记账、最终 settle | ✅ 已在 `task-local` 实现（`LocalFaults`），由 `LocalFaultsTest` 覆盖（含 ledger 写失败原子重试） |
| F7 | 时钟偏移 | 只影响 deadline 偏差，不影响顺序/恰一次 | ✅ TCK `clockSkewOnlyShiftsDeadlinesNotOrderOrAccounting`（双后端：过期任务不执行、未来 deadline 正常执行、顺序与恰一次不变） |
| F8 | 并发 submit/complete 版本冲突风暴 | 一胜一重试、无部分写入 | ✅ C15 |
| F9 | local JVM 崩溃全丢 | 文档定位，非 bug | ✅ 已文档化（`02` §6） |

## 4. 链路/流水线验收 — `docs/12` §14（core chain；`pipeline` 模块本身仍是骨架）

| # | 场景 | 状态 |
|---|---|---|
| P1 | 单链全程贯通、根 fork 恰 settle 一次 | ✅ `ChainedEngineTest`（三引擎三段） |
| P2 | handler 在 apply 后崩溃、ack 前 → 下级不被重复派发 | ✅ `ChainedEngineTest#crashAfterApplyBeforeAckDoesNotRedispatchNextStage` |
| P3 | mapper 抛异常 → 按失败策略收敛、当前 stage 进 DLQ | ✅ 已修复（mapper 失败=fatal stage 失败，经 onOutboxSuccess 透传；`mapperThrowsConvergesViaFailureEdgeAndDeadLetters`） |
| P4 | fan-out 0/1/n | ✅（空展开、单续、1:N） |
| P5 | 超 `maxFanOut` | ✅ `fanOutExceedingMaxFanOutFailsAsMapperFailureWithoutPartialDispatch` |
| P6 | 整链超时；root cancel（含运行中） | ✅ `wholeChainJoinTimeoutReportsPartialStageTrail`、`rootCancelWhileDownstreamRunningStopsNextStage` |
| P7 | stage 内重试不重复推进游标；旧 attempt 迟到成功被 fencing | ✅ 对应两用例均已落地 |
| P8 | 集成 builder 与 prebuilt Stage 两种建法结果一致 | ✅ `integratedAndPrebuiltBuildersProduceIdenticalResults` |
| P9 | 跨服务模式同 `TransitionEvent` 重投递只执行一次 | 🚫 二期（pipeline 模块骨架） |

## 5. 生命周期、发件箱、补偿 — `docs/09`、`docs/10`

| # | 点 | 状态 |
|---|---|---|
| L1 | hook 顺序（engine→type、afterExecute 反向）、beforeExecute 失败使任务失败 | ✅ `LifecycleChainTest`（单测） |
| L2 | 终态通知 hook 失败隔离 | ✅ `LifecycleChainTest`、hook 隔离集成测试 |
| L3 | outbox 与终态同 plan 原子；重试尝试条目丢弃、终态恰一次 | ✅ `OutboxTest`、TCK outbox |
| L4 | 终败时补偿任务派发（`onOutboxFailure` 与 onFail 同 plan） | ✅ `compensationDispatchedOnFinalFailureExactlyOnce` |
| L5 | 补偿重复投递幂等（业务状态检查 + 原 taskId 键） | ✅ `compensationIdempotentUnderDuplicateDelivery` |
| L6 | 补偿本身失败进 DLQ、不无限递归 | ✅ `compensationFailureDeadLettersWithoutRecursion` |
| L7 | cancel 时回滚（`09` §6） | ✅ `cancellationTriggersIdempotentRollback` |
| L8 | 父任务 catch 后整单补偿（`09` §7） | ✅ `parentBatchFailureDispatchesIdempotentCompensation` |
| L9 | `withCompensation` 原子 API（`09` §5.2） | 🚫 设计待定 |

## 6. 路由、worker 与平台

| # | 点 | 状态 |
|---|---|---|
| R1 | RoutedEngine：规则命中、fallback、explain 不提交、决策落账（Redis）、重复 ruleId 拒绝、谓词异常中断提交、RoutedFork（逐个路由、seal/cancel 扇出、全局 maxTasks、跨后端合并 join） | ✅ IT-06 + core/task-local `RoutedEngineTest` + `RoutedIntegrationTest#routedForkMerges…`（local+Redis） |
| R2 | worker 拉起模式：EAGER 预拉、LAZY PERMANENT 复用、LAZY ONESHOT 一任务一槽退出、显式 `requestWorker` | ✅ `WorkerPullBehaviorTest` |
| R3 | Spring Boot 自动装配出 manager/engine 且 call 通 | ✅ `TaskEngineAutoConfigurationTest` |
| R4 | Actuator 健康/指标（提交/完成/重试/DLQ 计数与 gauge） | ✅ `ActuatorObservabilityTest`、`TaskEnginePropertiesAndMetricsTest` |
| R5 | Admin 只读端点视图 + 有/无 manager 自动配置 | ✅ `TaskEngineAdminEndpointTest`、`…ExtraTest` |
| R6 | actuator 真实 HTTP 端到端暴露 | 🟡 端点逻辑已测，未起真实 Web 服务 |
| R7 | Codec：JSON/CBOR 往返、unicode/嵌套/边界值、畸形/错类型解码 | ✅ `JacksonCodecTest`、`JacksonCodecEdgeCasesTest` |
| R8 | K8s 后端 fake JobApi（spawn 形状、精确 stop、list/stats） | ✅ `K8sWorkerBackendOpsTest`、`K8sConfigAndOpsExtraTest` |
| R9 | 真实 K8s 集群 spawn/list/stop + spec/幂等/状态映射 | ✅ `K8sRealClusterSmokeTest` + `K8sRealClusterIntegrationTest`（环境门控，默认跳过）；清单见 `../integration-tests/INTEGRATION-TESTS.cn.md` |

## 7. 性能基线 — `docs/04` §1.3、`docs/13` §9

| # | 点 | 状态 |
|---|---|---|
| B1 | 基准 harness（吞吐 vs 并发、1k/10k fork） | ✅ `EngineBenchmark`（手动 main；CI 仅冒烟） |
| B2 | 大 fork 完成性 | ✅ 定档：local 20k 保留为 CI 测试（`largeForkCompletesAtScale`，约 13s）；100k 仅 benchmark（每次 CI 跑太慢太重，不作门槛） |
| B3 | Redis 每任务 round trip 数（claim+start+finish+ack 目标） | ✅ `RedisCommandAccountingTest` 用 `INFO commandstats` 断言每任务命令总数（c1 <70、c4 <90），且 c4 join 不等 PEL 回收（<5s） |
| B4 | payload 大小对吞吐影响；join 唤醒延迟（pub/sub vs poll） | ✅ 数字见 `13` §9（payload 16B/1KB/64KB；join 延迟受轮询粒度约束，5ms vs 50ms）。join 仅轮询——把 ledger `SignalBus` 接入 join 是未做的改进 |
| B5 | 回归门槛（含 `13` §9 记录的 Redis 并发≥4 join 退化） | ✅ 根因定位后收紧：`EnginePerfGateTest` Redis conc4/500 <8s（原 <90s）、local 10k <12s。退化根因为 GRACEFUL stop 中断在途 Redis I/O（已修） |

## 8. 阻塞 / 不在 v2.0

| 项 | 原因 |
|---|---|
| JDBC 适配测试套件 | `docs/11` 为草案，无实现 |
| `pipeline` 模块本身行为（core chain 之外） | 仅骨架包 |
| 结构化子 fork `link`（C16） | 扩展延后（`01` §3.6） |
| PER_TASK 订阅侧（`submitTracked`） | 延后（抛 `UnsupportedOperationException`） |
| DLQ replay/discard 操作 | ✅ 已实现（`04` §3.4 语义：新 fork 新任务、attempt 清零、deadline 按原窗口重算、幂等键 `dlq-replay:<taskId>`；丢弃留痕可查） |
| `withCompensation` 原子 API（L9） | 待定决策（`09` §5.2/§10） |
| 跨服务流水线模式（P9） | 二期（`12` §10） |

## 附录：按模块盘点（`src/test` 声明数）

| 模块 | 测试类（数量） |
|---|---|
| core (85) | `LedgerPolicyTest` 8 · `LedgerPolicyEdgeTest` 8 · `RetryPolicyTest` 5 · `EngineConfigTest` 5 · `HandlerRegistryTest` 4 · `LifecycleChainTest` 3 · `ModelValuesTest` 8 · `ApiValuesTest` 11 · `RoutedEngineTest` 15 · `ChainValidationTest` 7 · `SpiHelpersTest` 7 |
| task-local (73) | `LocalEngineTest` 6 · `LocalBehaviorTest` 12 · `WorkerPullBehaviorTest` 4 · `RoutedEngineTest` 6 · `DLQReadTest` 1 · `OutboxTest` 10 · `ChainedEngineTest` 21 · `LocalCodecTest` 5 · `LocalTaskEnginesExtraTest` 3 · `LocalFaultsTest` 4 (incl. compensation/cancel-rollback/batch-compensation and chain P5–P8 cases) |
| task-redis (21) | `RedisEngineTest` 4 · `DLQRedisTest` 1 · `OutboxRedisTest` 1 · `RedisBackendConfigExtraTest` 6 · `RedisStartupWarningsTest` 3 · `RedisOpsUnitTest` 5 |
| worker-local (7) | `LocalWorkerBackendOpsTest` 3 · `LocalWorkerBackendOpsExtraTest` 4 |
| worker-k8s (14) | `K8sWorkerBackendOpsTest` 3 · `K8sConfigAndOpsExtraTest` 6 · `K8sTemplateAndRestartTest` 4（假 API 单测；真集群测试已移入 integration-tests） |
| integration-tests (32，门控) | `K8sRealClusterSmokeTest` 1 + `K8sRealClusterIntegrationTest` 24 + `RedisK8sIntegrationTest` 7（Redis+K8s 端到端） |
| codec-jackson (11) | `JacksonCodecTest` 3 · `JacksonCodecEdgeCasesTest` 8 |
| spring-boot-starter (20) | `TaskEngineAutoConfigurationTest` 1 · `ActuatorObservabilityTest` 3 · `TaskEnginePropertiesAndMetricsTest` 4 · `TaskEngineK8sWorkerAssemblyTest` 4 · `OpenTelemetryLifecycleTest` 5 · `ActuatorHttpEndToEndTest` 2 · `TaskEngineRedisAssemblyTest` 1 |
| admin (21) | `TaskEngineAdminEndpointTest` 3 · `TaskEngineAdminEndpointExtraTest` 6 · `TaskEngineAdminMutationsEndpointTest` 4 · `TaskEngineAdminMonitorViewTest` 5 · `AuditIdentityTest` 3 |
| conformance (declared 31 + abstract 26×2) | `FeatureIntegrationTest` 6 (5 ×2 backends + join wake-up) · `RoutedIntegrationTest` 5 · `LocalConformanceTest` 3 local-only (oversized payload/result, 20k-fork) · `RedisConformanceTest` 6 (two-node fencing ×2, poison, retention, CLIENT-PAUSE partition, promotion exactly-once) · `LocalRestartChaosTest` 1 · `RedisRestartChaosTest` 2 · `EngineBenchmarkSmokeTest` 2 · `MonitorIntegrationTest` 2 · `WorkerReconcileIntegrationTest` 1 · `ChainOutboxDualBackendIntegrationTest` 6 · `EnginePerfGateTest` 2 · `RedisCommandAccountingTest` 1 |
| monitor-local (2) | `InMemoryMonitorTest` 2 |
| monitor-jdbc (1) | `JdbcMonitorTest` 1 (H2) |
| demo (11) | `LocalDemoTest` 1 · `ChainDemoTest` 4 · `OutboxDemoTest` 1 · `DemoAppsExtraTest` 4 |
| pipeline (1) | `PackageSmokeTest` 1 |

> 沿革：feature 矩阵/混沌/链式测试 2026-12 前位于 `demo`，现已随本文档迁入 `conformance`。
