# 14 - 测试清单（已测 feature 盘点）

> 记录仓库当前所有自动化测试覆盖的 feature 与后端，作为回归对照表。
> 测试顺序定案见 `04` §1（实现+单测 → demo 验证 → Testcontainers → conformance 收尾）。

## 运行方式

```bash
mvn test                                   # 全 reactor（core/local/redis/k8s/codec/starter/demo）
mvn -pl task/task-redis -am test           # 只跑 Redis 集成（需要本机 Docker）
mvn -pl conformance -am test -Dtest=FeatureIntegrationTest
```

- Redis 相关测试用 Testcontainers 拉 `redis:7-alpine`，固定映射端口 `16379`，Ryuk 已禁用（本机 Docker 端口分配不稳定），容器由测试类自己启停；
- 其余模块测试无外部依赖（K8s 后端用 fake JobApi，不连真集群）。

## Feature 集成矩阵（同一套场景 × 两后端）

用例类：`conformance` 模块的 `FeatureIntegrationTest`，参数化枚举 `Backend { LOCAL, REDIS }`。
每个场景在两个后端各跑一遍，断言完全相同——这是当前替代 TCK 的跨后端一致性验证。

| # | Feature 场景 | 断言要点 | LOCAL | REDIS |
|---|---|---|---|---|
| IT-01 | submit → join 全成功 | 结果按提交顺序、×2 结果正确 | ✓ | ✓ |
| IT-02 | 可重试失败后成功（retry） | attempts=2、第二次结果正确（Redis 走延迟提升） | ✓ | ✓ |
| IT-03 | fatal 失败进 DLQ | failures=1、broker 状态 deadLetters ≥ 1 | ✓ | ✓ |
| IT-04 | 暂停时 cancel 整 fork | state=CANCELLED、handler 从未执行 | ✓ | ✓ |
| IT-05 | 优先级 claim 顺序（低先提交、高后提交，单槽位串行化在 LocalBehaviorTest 严格断言序；本矩阵只断言均完成） | 两条均完成 | ✓ | ✓ |
| IT-06 | RoutedEngine 跨后端路由：大输入路由到 Redis 引擎、小输入回落本地引擎；RouteDecision 落账 Redis（`RoutedIntegrationTest`，不属于 5×2 矩阵） | call 命中正确目标；账本记录含 ruleId/targetQueue | ✓（回落） | ✓（路由目标） |

配套的简易 demo 验收在 `LocalDemoTest`（数字 ×2 求和输出），不属于本矩阵。

## 已有测试盘点（按模块）

| 模块 | 测试类 | 数量 | 覆盖内容 |
|---|---|---|---|
| core | `LedgerPolicyTest` | 8 | submit 分配序号、sealed 拒绝、SKIP 判定、成功 settle、重试状态与延迟副本、失败写 DLQ、空 fork seal |
| core | `RetryPolicyTest` | 5 | 指数退避与封顶、attempt 边界、none/fixed、参数校验 |
| core | `EngineConfigTest` | 5 | 默认值、concurrency 别名、EAGER 组合校验、queue 必填 |
| core | `HandlerRegistryTest` | 4 | 重复 typeId 拒绝、未知类型、指纹稳定性（注册序无关）与敏感性（schema/codec/集合） |
| core | `LifecycleChainTest` | 3 | 钩子顺序（engine 先行 / afterExecute 反向卸载）、终态钩子失败隔离、beforeExecute 失败透传 |
| task-local | `LocalEngineTest` | 6 | 顺序结果、重试成功、fatal 进 failures、幂等重提交不重复执行、call 单结果、暂停下 cancel 不执行 |
| task-local | `LocalBehaviorTest` | 11 | 空 fork、seal 后提交被拒、未知类型拒绝、maxTasks 拒绝、NONE 模式、优先级领取序、FAIL_FAST 快返而慢任务在途、WAIT_ALL 收双失败、deadline 过期不执行、retention 到期 EXPIRED、双 engine 指纹冲突启动失败 |
| task-local | `WorkerPullBehaviorTest` | 4 | EAGER 预拉、LAZY PERMANENT 按需拉且闲置复用、LAZY ONESHOT 一任务一槽位退出、显式 requestWorker bootstrap |
| task-local | `RoutedEngineTest` | 6 | 路由规则命中、fallback、explain 不提交、决策落账（目标后端 TaskRecord）、重复 ruleId 拒绝、谓词异常中断提交 |
| task-local | `DLQReadTest` | 1 | 死信经后端 SPI 与引擎门面可读（envelope/error/deadAt、limit 语义） |
| task-local | `OutboxTest` | 5 | handler enqueue 投递通知任务、onSuccess/onFailure 钩子 enqueue、重试尝试条目丢弃（终态恰一次） |
| task-local | `ChainedEngineTest` | 13 | 三引擎三段链经 outbox 续链钩子端到端（order→notify→audit，每跳 payload 映射）、重复 stage 与未知 type 拒绝 |
| worker-local | `LocalWorkerBackendOpsTest` | 2 | spawn 按幂等键去重、stop 中断后列表排空（含 list/stats 映射） |
| task-redis | `RedisEngineTest` | 4 | submit/join（Streams+Lua）、重试延迟提升（ZSET+HASH→stream）、投影快照只取目标 task、指纹单调写入规则 |
| task-redis | `DLQRedisTest` | 1 | 死信可从 DLQ stream 读取（XRANGE 解码 envelope/error/deadAt） |
| task-redis | `OutboxRedisTest` | 1 | outbox 条目经 Lua RPUSH 与 succeed plan 一起落账、relay 投递通知任务、mark-sent 后 pending 排空 |
| codec-jackson | `JacksonCodecTest` | 3 | JSON/CBOR record 往返、坏字节解码失败 |
| worker-k8s | `K8sWorkerBackendOpsTest` | 3 | Job-per-worker 幂等 spawn 与构建形状、按 handle 精确 stop、list/stats 状态映射（fake JobApi） |
| worker-k8s | `K8sRealClusterSmokeTest` | 1 | 真集群冒烟（环境变量门控 TASKENGINE_K8S_SMOKE=true）：对真实 API server 的 spawn/list/stats/stop，使用一次性命名空间 |
| spring-boot-starter | `TaskEngineAutoConfigurationTest` | 1 | 上下文装配出 EngineManager bean、orders engine 建成且 call 通 |
| spring-boot-starter | `ActuatorObservabilityTest` | 3 | 健康指示器 UP 与分引擎明细、提交/完成计数器、失败后死信计数器与 DLQ gauge |
| admin | `TaskEngineAdminEndpointTest` | 3 | 只读端点视图（engines/deadLetters/fork）与自动配置注册 |
| conformance | `LocalConformanceTest` / `RedisConformanceTest` | 24 | TCK 抽象契约套件（16 场景 × 2 后端）：submit/join 顺序、重试、DLQ 读取、启动前取消、密封、未知类型、maxTasks、优先级 claim、deadline、幂等、call、outbox 跨引擎投递、seal/submit 竞态、并发 submit/complete churn、cancel 与运行中 handler 竞态、lease reclaim fencing |
| conformance | `LocalRestartChaosTest` / `RedisRestartChaosTest` | 2 | 混沌：local 在飞任务被 abort 后引擎重启重投递；Redis 容器重启（AOF 回放）后队列存活 |
| demo | `LocalDemoTest` | 1 | 极简 demo 端到端输出断言（输入求和） |
| conformance | `FeatureIntegrationTest` / `RoutedIntegrationTest` | 5 + 3 | 自 demo 模块迁入：跨后端 feature 矩阵（IT-01..IT-05 参数化 ×2）与 RoutedEngine 路由/决策落账（IT-06） |
| conformance | `LocalConformanceTest`（local 专属新增） | 6 | 多 waiter join 一致、超时后重 join、AGGREGATE/PER_TASK 模式、pause/resume、drain 等待在途任务、hook 抛异常隔离 |
| demo | `OutboxDemoTest` | 1 | Outbox demo 端到端 |
| demo | `DemoAppsExtraTest` | 4 | demo 入口：runDemo 输出/求和、outbox demo 运行、三个 demo app 的 main 存在性 |
| demo | `ChainDemoTest` | 4 | 极简链式 demo：1:1 单续、单引擎 1:N 展开、多引擎主链+通知扇出（数字流水线，sum 校验） |

总计 `src/test` 下声明 218 个测试方法（另有 16 个抽象 TCK 场景在两后端各跑一遍；`FeatureIntegrationTest` 的 5 场景参数化 ×2 后端 = 10 次执行）。

## 已知未覆盖（待补，按计划顺序）

- **Conformance/TCK**：已落地（上方抽象套件 16 场景 × 双后端 + 两例混沌 + 6 例 local 专属）；故障注入深度（哨兵切换时序、脑裂）仍待补；
- **K8s 真集群**：spawn/list/stop 只用 fake 验证了构建与映射，未连真 API server；
- **混沌窗口**：Redis 主从切换、网络分区、worker kill -9 后的 reclaim 时序（`08` 验收清单 §6）；
- **性能基线**：吞吐与 join 延迟（`13` §9 的压测门槛，含 guard 策略验证）；
- 下一版 feature 对应的新测试随 feature 本身排期（路由、outbox、DLQ 的 consume/replay、PER_TASK 信号等）。

> 注（2026-12）：原位于 `demo` 模块的集成测试（`FeatureIntegrationTest`、`RoutedIntegrationTest`）已迁入 `conformance`；本文档亦自 `docs/14-integration-tests.cn.md` 迁至 `conformance/`。
