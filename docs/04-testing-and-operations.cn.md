# 04 - 测试、可观测性与运维

## 1. 测试策略

**流程定案（用户）：不采用 TDD；首版按"实现+单测 → demo 验证 → Testcontainers → conformance"顺序收尾**：设计文档已足够具体，先完整实现并配单元测试；以设计契约（`08` 验收清单）为测试预言来源后置补测。随后跑几个 demo 场景验证、再做 Testcontainers 真容器集成测试，全绿后补 conformance（TCK）作为发布门槛。独立的 demo 模块仍放下一版，只是其 demo 验证动作在本版顺序内执行。

分四层，越往下越慢：

| 层 | 范围 | 工具 | 目标 |
|---|---|---|---|
| L1 单元 | core 状态机、重试策略、序列化 | JUnit 5 | 纯逻辑，无 IO |
| L2 契约（TCK） | local 与 redis 同跑同一套用例 | `task-engine-conformance` | 语义一致 |
| L3 集成/混沌 | 真实 Redis、崩溃、网络 | Testcontainers + Toxiproxy | 至少一次、不丢 fork |
| L4 性能 | 吞吐、join 延迟、Redis 往返 | JMH | 回归基线 |

### 1.1 契约测试（TCK）

`task-engine-conformance` 提供抽象基类 `AbstractEngineConformanceTest`，后端只负责创建
`TaskEngine`。local 与 redis 都必须通过。**已落地**：26 个抽象场景在双后端运行（下方清单减去延期/阻塞项），另有分后端用例（Redis：双节点 fencing、毒丸 payload、retention 到期、CLIENT PAUSE 分区、提升恰一次；local：超大 payload/result、20k fork）、混沌用例（执行中中止重投、AOF 重启、在线 Redis 重启、outbox 重投故障）与双后端链/outbox 测试。覆盖状态见 `conformance/conformance-tests.md`。

必须覆盖：

- **提交/join**：空 fork、单任务、批量、多等待者、重复 join、超时后再次 join。
- **seal 竞态**：seal 与 submit 并发，最多一个成功；seal 后 pending 归零立即 DONE。
- **结果**：`NONE / AGGREGATE / PER_TASK`；结果按 sequence 排序；gather 确定性。
- **失败**：可重试、不可重试、超过 maxAttempts、死信、`WAIT_ALL` 与 `FAIL_FAST`。
- **重试**：退避、jitter 范围、pending 不减少、延迟期间不“假空闲”。
- **取消**：队列中、运行中、整个 fork、子 fork 传播、取消与成功竞态。
- **链接**：父子 fork、父 join 等待子、子失败策略、递归取消。
- **生命周期**：pause/resume、drain（含延迟重试与 open fork）、优雅/强制 stop。
- **fencing**：模拟旧 attempt 迟到结果，必须被忽略。
- **poison**：未知 typeId、坏 payload、超限 payload/result → 死信且不阻塞队列。
- **registry**：fingerprint 不一致时启动失败。
- **TTL**：retention 到期后 join 返回 EXPIRED；结果不被提前删除。

### 1.2 故障注入

local 适配器提供测试专用钩子：

```java
LocalFaults.crashAfterExecute();
LocalFaults.dropNextAck();
LocalFaults.pauseRenewal();
LocalFaults.failLedgerWriteOnce();
```

redis 适配器通过容器/Toxiproxy：

- kill consumer 进程/线程；
- Redis 重启（AOF）；
- 网络分区、超时；
- 主从切换；
- 时钟偏移（仅影响 deadline，不影响 ledger 顺序）。

每个故障都对应一个断言：不丢 fork、不重复记账、最终 settle、结果一致。

### 1.3 性能基线

- 小任务吞吐（tasks/s）随 concurrency 的变化；
- join 唤醒延迟（pub/sub vs poll）；
- Redis 每任务往返次数（目标：claim 1 + start 1 + finish 1 + ack 1，可 pipeline）；
- payload 大小对吞吐的影响；
- fork 规模（1k / 10k / 100k）对内存与 join 时间的影响。

实测基线（2026-12-13，GB10 主机，conformance 模块 `EngineBenchmark`）：见 `13` §9。

## 2. 可观测性

### 2.1 事件

每个 engine 暴露事件流（无静态单例）：

```java
public interface EventStream extends AutoCloseable {
    void subscribe(Consumer<EngineEvent> listener);
}
```

事件类型：

```
TASK_SUBMITTED, TASK_STARTED, TASK_SUCCEEDED, TASK_RETRY_SCHEDULED,
TASK_FAILED, TASK_CANCELLED, TASK_DEAD_LETTERED,
FORK_CREATED, FORK_SEALED, FORK_SETTLED, FORK_CANCELLED, FORK_EXPIRED,
WORKER_STARTED, WORKER_STOPPED, JOIN_WAITED, JOIN_TIMED_OUT
```

事件只带 id、type、attempt、时间、错误码，不带 payload/result（可能很大且含敏感数据）。

### 2.2 指标

命名建议（Micrometer 适配器在 starter 中提供）：

```
worker.tasks.submitted          counter   {queue,type,role}
worker.tasks.completed          counter   {queue,type,outcome}
worker.tasks.retried            counter   {queue,type}
worker.tasks.dead_lettered      counter   {queue,type,reason}
worker.tasks.in_flight          gauge     {queue}
worker.queue.depth              gauge     {queue}
worker.queue.oldest_age_seconds gauge     {queue}
worker.delayed.depth            gauge     {queue}
worker.dlq.depth                gauge     {queue}
worker.fork.open                gauge     {queue}
worker.fork.pending             gauge     {queue}
worker.join.latency             timer     {queue,outcome}
worker.join.timeouts            counter   {queue}
worker.lease.renew_failures     counter   {queue}
worker.lease.reclaimed          counter   {queue}
```

> **实现状态**：gauges（`worker.queue.depth`、`worker.tasks.in_flight`、`worker.delayed.depth`、`worker.dlq.depth`、`worker.workers.active`）与计数器 `submitted/completed/retried/dead_lettered` 已在 starter 落地（`TaskEngineMeterBinder` + `MetricsLifecycle`，标签按上表）。join 延迟与租约类计数器待核心事件钩子补齐。健康检查：`TaskEngineHealthIndicator` 在可报告各引擎状态时返回 UP 并附分引擎明细。

### 2.3 日志与追踪

- worker 日志 MDC：`queue`、`taskId`、`forkId`、`type`、`attempt`。
- envelope 携带 W3C `traceparent`（由 `TaskOptions.traceparent` 设置，通常取自 producer 当前上下文）；worker 创建对应 span。OpenTelemetry 适配已在 starter 提供（可选 `opentelemetry-api` 依赖）：存在 `OpenTelemetry` bean 时，`OpenTelemetryLifecycle` 每个 attempt 起一个 `task.execute` consumer span，父上下文取自 envelope 的 `traceparent`。
- 不打印 payload/result 原文；需要排查时打印长度、类型、hash。

> **Admin 端点**：`task-engine-admin` 模块注册一个只读 Actuator 端点（`taskengine`）：`GET /actuator/taskengine` 列引擎视图、`/actuator/taskengine/engine/{name}` 单引擎、`/actuator/taskengine/deadLetters/{name}?limit=` 死信、`/actuator/taskengine/fork/{name}/{forkId}` fork 快照+结果。默认该端点无写操作；`taskengine.admin.mutations-enabled=true` 时另有 opt-in 端点 `taskengineMutations` 暴露 DLQ 重放/丢弃（审计写入 `taskengine.admin.audit` logger，自身不带用户身份）。暴露遵循标准 actuator 管理配置（`management.endpoints.web.exposure.include=taskengine`，需要 web 应用）。

## 3. 运维手册要点

### 3.1 部署形态

| 形态 | 说明 |
|---|---|
| 单体 | 每个应用节点 `FULL`，既是 producer 又是 worker |
| 前后端分离 | 前端 `PRODUCER`（concurrency=0），工作节点 `WORKER` |
| 专用队列 | 小任务/重任务各自一个 engine（queue），不同并发 |
| 大小任务混合（路由） | `RoutedEngine` 按规则分发：小任务→常驻 engine（`EAGER+PERMANENT`），大任务→oneshot engine（`LAZY+ONESHOT`，外部 scaler 拉 Job）|
| 常驻队列 | `EAGER + PERMANENT` 长驻 Deployment（short 队列） |
| 大任务队列 | `LAZY + ONESHOT` Job：外部 scaler 按 backlog 拉起单任务 Pod（long 队列） |
| 流水线 | 同一 engine 内用 linked child fork；跨 engine 同步编排用父任务；自动续链用可选 pipeline 模块（`docs/12`，同存储模式） |

### 3.2 扩缩容

- 指标：stream lag、queue depth、oldest age、in-flight。
- 节点数扩缩容：增加 worker 节点（同一 consumer group）；进程内槽位由 WorkerSupervisor 的 spawnMode/maxSlots 控制（见 `01` §5.2）。
- 缩容：`pause` → `drain(timeout)` → 退出；未完成的消息由租约回收。
- 默认不用“每任务一个 K8s Job”形态；大任务队列如需该形态，用可选模块 `task-engine-k8s` 的 `K8sWorkerBackendOps`（接口在 core，实现不进 core 依赖）。

### 3.3 常见故障

| 症状 | 排查 |
|---|---|
| fork 一直不 settle | pending 是否有 link 未完成；子 fork 是否卡住；延迟队列是否有任务 |
| join 超时但任务已完成 | 结果是否超限；retention 是否过短；poll/pubsub 连接 |
| 大量 reclaim | handler 太慢或阻塞；续租线程是否存活；visibility 是否过短 |
| 重复执行 | 正常 at-least-once；检查 handler 幂等；查看 delivery count |
| DLQ 增长 | 未知 typeId、反序列化失败、毒消息、持续业务失败 |
| Redis 内存增长 | fork 未过期、结果过大、stream 未清理、PEL 积压 |

### 3.4 死信处理

- `DeadLetterSource` 提供 peek 式列表/详情/按类型错误码统计；
- 重放与丢弃已在 **`TaskEngine` facade 实现**（`2a8e78d`）：重放为**新 fork 的新任务**（attempt 清零、deadline 按原窗口重算、幂等键 `dlq-replay:<taskId>`），丢弃记录原因留痕；
- admin Actuator 端点**刻意保持只读**（HTTP 写操作需先定鉴权/审计，另行跟踪）。
- 死信包含原始 envelope、attempts、错误码/类名/消息、时间。

### 3.5 安全

- 不使用 Java 反序列化；codec 只接受注册类型。
- Redis TLS + ACL，禁止公网访问。
- 每个 engine 独立 key 前缀；生产环境不允许任意客户端写入 stream。
- 对 payload/result 大小、fork maxTasks、retention 设置硬上限。
- handler 是代码，只能由受信部署提供；不要把用户输入当作 typeId。

**Admin 端点安全**：只读的 `taskengine` 端点与 opt-in 的 `taskengineMutations` 端点（DLQ 重放/丢弃，
`taskengine.admin.mutations-enabled=true`）自身不带身份。不要公网暴露：用 Spring Security（HTTP Basic/角色）
或带认证的网关保护 `/actuator/taskengine*`，例如在 `EndpointRequest.to("taskengine", "taskengineMutations")`
上要求 `ADMIN` 角色的 `SecurityFilterChain`，并配置 `management.endpoints.web.exposure.include`。
每次变更都会在 `taskengine.admin.audit` 写审计行：action、engine、task id、（丢弃时）reason，
以及尽力而为的 `user=`（有 Spring Security 主体则取之，否则取 MDC 的 `user` 键，再否则 `anonymous`）——
端点置于鉴权之后，审计轨迹即可归因。

## 4. 代码注释约定（实现期要求）

以下场景必须在代码注释里写明原因（不只写“做什么”，要写“为什么是这个场景”）：

- **Worker（循环体）的三个 SKIP 分支**：claim 之后 `onStart` 判定 `SKIP_TERMINAL`（ack 丢失后重投递，已终态不再执行）、`SKIP_CANCELLED`（排队时已被取消）、`SKIP_STALE`（旧 attempt 的重复投递）——各自注释触发场景与为何调用 `discard`；
- **`complete` 调用点**：注释“ledger 已落终态/延迟副本在先、钩子在中间、ack 在最后”的顺序不变量（I2），防止后人调换顺序；
- **ForkLedger/Lua 关键校验点**：attempt/终态校验、seal 与 submit 的互斥判定、pending 归零 settle，注释注明对应的 `08` 原子性编号（A1/A4/A13 等）；
- **重试路径**：`onRetry` 处注释“先落延迟副本再 ack”和“重试不减 pending”的原因；
- **锁临界区**：注释锁的范围（单 fork、只罩字段更新）与锁外回调的约定（结论代码化）。

背景：这些场景评审时靠口头推导了多轮，不写进注释、后人看代码必然重问一遍。
