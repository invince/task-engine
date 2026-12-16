# 01 - 核心模型与运行时

本文定义 `task-engine-core`：与后端无关的任务模型、fork/join 语义、状态机、SPI 和运行时。
本地与分布式适配器必须满足这里的契约。

## 1. 术语

| 术语 | 含义 |
|---|---|
| **Engine** | 一个逻辑队列（queue）+ handler 注册表 + worker 预算。一个 JVM 可以有多个 engine。逻辑 engine key 即 `queue` 名（如 `orders`）；进程实例另有实例 key（pod 名 + 启动 UUIDv7）作 consumer/租约 owner。 |
| **TaskType&lt;I,O&gt;** | 已注册的任务类型：`typeId` + 输入/结果类型 + handler + 默认重试策略。 |
| **TaskHandler&lt;I,O&gt;** | 节点上的代码：`O handle(I input, TaskContext ctx)`。 |
| **TaskEnvelope** | 在 broker 中传递的消息：任务 id、fork id、typeId、payload、attempt、deadline、trace 等。 |
| **TaskId** | 逻辑任务 id，跨重试不变（系统生成 UUIDv7，时间有序；如 `019f3a2d-91ab-7e77-…`）。业务判断键另用确定性 `(forkId, idempotencyKey)`，不拿随机 id 当判断键。 |
| **ForkId** | join 作用域 id。系统生成 UUIDv7，或调用方以业务批次 id 确定性派生（如 `batch:order-import:20261211-42`），后者支持整批重跑复用同一 fork。 |
| **Fork&lt;R&gt;** | 一次 fork/join 的批次作用域+ 句柄：submit、seal、join、cancel。内含多条 task 记录（扩展期另含子 fork link 义务）。 |
| **TaskRef** | `(taskId, forkId, sequence)`，submit 的轻量返回值。 |
| **TaskHandle&lt;O&gt;** | `TaskRef` + 每任务 `CompletableFuture<O>`（仅 `PER_TASK` 结果模式）。 |
| **Link** | 父 fork 对子 fork 的等待义务：父 fork 的 pending 计数包含它。 |
| **Attempt** | 执行尝试序号，从 1 开始；作为 fencing token。 |
| **Delivery** | 一次物理投递：`envelope + deliveryId + deliveryCount + consumerId`；`effectiveAttempt = max(envelope.attempt, deliveryCount)` 供 fencing。claim 产生、complete/discard 终结，renew 延长其租约。 |
| **Lease / Visibility** | worker 对一条消息的租约；超时后可被其他 worker 重新领取。 |
| **Ledger** | 权威状态：fork 计数、任务终态、结果。不是缓存。 |

## 2. 任务模型

### 2.1 TaskType

```java
public final class TaskType<I, O> {
    public String id();
    public Class<I> inputType();
    public Class<O> resultType();
    public TaskHandler<I, O> handler();
    public RetryPolicy retryPolicy();
    public Duration defaultTimeout();
    public List<TaskLifecycle> lifecycle();
}
```

创建：

```java
TaskType<LoadReq, Loaded> LOAD = TaskType
        .of("order.load", LoadReq.class, Loaded.class, (req, ctx) -> loader.load(req))
        .withRetry(RetryPolicy.exponential(
                3, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30)))
        .withTimeout(Duration.ofMinutes(2))
        .withLifecycle(new LoadMetrics());
```

约束：

- `typeId` 在一个 engine 内唯一，整串即身份（系统按整串精确匹配、不解析），建议 `domain.action`（如 `order.enrich`）的纯类型名、**不带版本后缀**：后缀无人解析也无人检查，加了只是过度设计。真需要不兼容的契约变更时改用新的类型名（如 `order.enrich2`），新旧类型可并存注册；兼容演进靠 payload 加字段不破格式。它不是单个 task 实例的版本（实例身份是 `taskId`，执行次序是 `attempt`）。
- 所有可能消费该队列的节点必须注册**相同**的 TaskType 集合。Engine 启动时用
  registry fingerprint 与队列元数据比对，不一致则 fail-fast。
- 滚动升级时通过新 `typeId` 版本或先 drain 旧节点来保证兼容。

### 2.2 TaskHandler

```java
@FunctionalInterface
public interface TaskHandler<I, O> {
    O handle(I input, TaskContext ctx) throws Exception;
}
```

规则：

- **返回值就是结果**。不需要手动 complete future。
- **抛异常就是失败**。不抛异常且正常返回就是成功。
- handler 必须是**幂等**的：at-least-once 意味着同一 `taskId` 可能执行多次。
  `ctx.taskId()` 在重试间不变，`ctx.attempt()` 递增。
- handler 是节点上的 bean/对象，可以注入 Spring 依赖；**payload 只是数据**，
  不携带 handler，也不需要 `SpringContextHolder`。
- 取消是协作式的：检查 `ctx.cancellation().isCancelled()`，响应线程中断。
- 长任务不需要自己续租：运行时自动续租；`ctx.heartbeat()` 保留给特殊场景。
- **payload 不携带生命周期回调**：`onError`/`onRollbackBeforeRetry` 这类对象内方法不再存在。
  生命周期统一为注册在 `TaskType`/`TaskEngine` 上的 `TaskLifecycle`（监控、日志、资源
  初始化等）；关键回滚仍由补偿任务承担。见 `10-lifecycle.md` 和
  `09-failure-and-compensation.md`。

### 2.3 TaskContext

handler 执行时的**运行时视图**（对象、只活在这次 attempt 内，worker 在 `onStart` 返回 `PROCEED` 后构建、执行结束即丢弃）。与另外两个每-task 对象分工：`Envelope`=broker 里的消息（payload+身份），`TaskRecord`=ledger 里的持久状态，`TaskContext`=执行期给代码的那份（身份/attempt/时刻/取消/续租/派生子 fork）。生命周期钩子共用同一份。

```java
public interface TaskContext {
    TaskId taskId();
    ForkId forkId();
    String typeId();
    int attempt();

    Instant submittedAt();
    Instant startedAt();
    Optional<Instant> deadline();

    /** 距离 deadline 的剩余时间；无 deadline 时返回 fallback（不小于 0）。 */
    default Duration remaining(Duration fallback) {
        return deadline()
                .map(d -> {
                    Duration left = Duration.between(Instant.now(), d);
                    return left.isNegative() ? Duration.ZERO : left;
                })
                .orElse(fallback);
    }

    CancellationToken cancellation();
    void heartbeat();

    // forkChild 为扩展项，v2.0 不实现
    <R> Fork<R> forkDetached(ForkOptions options);  // 不链接

    Map<String, String> tags();
}
```

> 生命周期钩子（`TaskLifecycle`）通过 `TaskContext`/`TaskOutcome` 读取任务信息；
> 具体阶段与执行顺序见 `10-lifecycle.md`。

`forkChild`（结构化链接派生）降级为扩展预留：v2.0 只保留 `forkDetached`，自动续链走 pipeline 模块（`docs/12`）。设计存档见 3.6 与 。

### 2.4 失败分类

| 异常 | 处理 |
|---|---|
| `RetryableTaskException(code, msg)` | 按策略重试（若还有 attempt） |
| `FatalTaskException(code, msg)` | 不重试，直接失败/死信 |
| `TaskCancelledException` | 取消，不重试 |
| `TaskTimeoutException` | 由运行时产生；按策略决定是否重试 |
| 其他 `Exception` | 默认按 `RetryPolicy.retryOn` 判定（默认：可重试） |
| `Error` | 不重试，失败/死信；worker 继续运行 |
| 反序列化/未知 typeId | 不重试，立即死信（poison message） |

跨进程的错误不能任意反序列化 `Throwable`。统一记录为：

```java
public record TaskError(
        String code,        // 业务错误码，可为 null
        String type,        // 异常类名
        String message,
        boolean retryable,
        String stackTrace   // 可选，截断
) {}
```

本地模式可以额外保存 `transient Throwable cause` 供调试，但 JoinResult 的语义字段一致。

### 2.5 Payload / Result 编解码

- **禁止 Java 原生反序列化**（`ObjectInputStream`）。
- `Codec` SPI：`encode(value, type)` / `decode(bytes, type)`；默认 Jackson CBOR，
  可选 JSON。类型来自 handler registry 的 `inputType` / `resultType`，不接受任意多态类型。
- payload/result 大小有上限（`maxPayloadBytes` / `maxResultBytes`）；超限按 fatal 处理，
  防止 Redis 内存被单条消息打爆。
- 本地适配器可以走 `DirectPayload`（对象引用），不强制序列化；分布式适配器必须编码。
  对 API 调用方透明。

## 3. Fork / Join 语义

### 3.1 ForkOptions

```java
public record ForkOptions(
        String name,                 // 仅展示/排查
        ResultMode resultMode,       // NONE | AGGREGATE | PER_TASK
        Duration retention,          // fork 终态后状态/结果的保留时长（从 settle 时刻起算）
        int maxTasks,                // 硬上限防无限增长；满后 submit 拒绝，调用方拆 chunk 多个 fork（见 `docs/13` §7）
        boolean includeLinkedResults,
        Map<String, String> tags
) {}
```

`ResultMode`：

| 模式 | 存储 | 能力 |
|---|---|---|
| `NONE` | 不存结果 | 只关心完成/失败计数；最省内存 |
| `AGGREGATE` | 存每条成功结果 | `join()` 返回结果列表，可 merge |
| `PER_TASK` | 存储同 `AGGREGATE`（每条结果本就单独落盘）+ 每任务完成信号 | 额外支持 `submitTracked` 返回 `TaskHandle`，不等整批 join 即可等单个结果；差异在信号与句柄，不在存储 |

默认 `AGGREGATE`（定案；`NONE` 显式开启）。空 fork 合法。retention 默认 **24h**，可由 `EngineConfig.defaultForkRetention` / `ForkOptions` 覆盖（定案）。

### 3.2 submit

单任务选项（guidance：能缺省的全部可空、builder 构建；deadline/tags 见下方解析链）：

```java
public enum Priority { LOW, NORMAL, HIGH }

public record TaskOptions
        Map<String, String> tags    // 可空：随信封传播(路由谓词/上下文标签用)
) {}
```

重试策略最终解析链（submit 时定死、写进 envelope，worker 照信封执行）：`TaskOptions.retryPolicy`（单任务覆盖）?? `TaskType.retryPolicy` ?? `EngineConfig.defaultRetry`。覆盖值须在引擎上限内（超限 submit 时拒绝，防单任务无限重试）；指纹只管类型默认策略，实例策略随信封走、不进指纹。

优先级语义：只影响同一 queue 内的 claim 先后（高优先先领），不影响结果的 `sequence` 排序（仍是提交顺序），也不抢占在途任务。Redis 实现为优先级分道（high/normal/low 三条 stream 分道 claim）、本地为分级队列；严格优先可能饿死低优先分道的问题留待§9 压测后决定是否加权。
`deadline` 解析链：`TaskOptions.deadline`（绝对时刻）?? submit 时刻 + `TaskType.defaultTimeout`；到期语义不变（§3.9：执行前已过期由 onStart 按超时策略处置、执行中供剩余时间并可中断）。
`tags` 随 envelope 传播：路由谓词可读、`TaskContext.tags()` 可见；只做透传与筛选，不自动进指标维度（防高基数）。

```java
public interface Fork<R> extends AutoCloseable {
    ForkId id();

    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input);
    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions options);
    <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> type, I input);

    void link(Fork<?> child);          // 扩展项，v2.0 不实现（§3.6）
    void seal();

    JoinResult<R> join(Duration timeout);
    JoinResult<R> join(Duration timeout, JoinOptions options);

    ForkStatus status();
    void cancel();

    @Override
    void close();   // 只 seal，不阻塞
}
```

- 只有 `OPEN` 状态可以 submit；seal 之后抛 `ForkClosedException`。
- 提交本身不是幂等操作：如果调用方在收到回复前超时重试，可能重复提交。需要幂等时传
  `TaskOptions.idempotencyKey`（按 `(forkId, key)` 在 `apply` 内去重，retention 内重复提交返回已有 `TaskRef`）；
  不传时系统生成 `UUIDv7` 的 `taskId`，只保唯一、不防重复。
- `sequence` 由 ledger 单调分配，用于 join 结果排序。
- `submitTracked` 需要 `resultMode == PER_TASK`，否则 `UnsupportedOperationException`。
- 提交必须满足持久化不变量：**消息在 broker 中可见之前或同时，fork pending 已增加**。
  该操作由 `ForkLedger.onSubmit` 生成包含 `Enqueue` 的 `TransitionPlan`，再由
  `TaskBackendOps.apply` 原子落盘；不存在“ledger 提交后再入队”的第二个事务。

提交时序。ForkId 持久化约定：调用方应把 `ForkId` 落到业务存储，需要跨进程恢复 join 时配合后续的 attach 扩展；没人 join 的孤儿 fork 靠 retention 自然过期。

```mermaid
sequenceDiagram
    participant App as App 代码
    participant Fork as Fork 句柄
    participant Ledger as StandardForkLedger
    participant Ops as TaskBackendOps.apply
    participant Q as Broker 队列(stream)
    participant Sup as Supervisor
    App->>Fork: submit(type, input, options)
    Fork->>Ledger: onSubmit(envelope)
    Ledger->>Ops: snapshot(fork, 投影: fork头 + 幂等键查在)
    Ops-->>Ledger: ForkSnapshot(version, state, pending...)
    Ledger->>Ledger: LedgerPolicy 算 plan
    Note over Ledger: CreateFork(首次)? / SetTask(QUEUED, seq, idemKey)<br/>UpdateFork(pending++/submitted++) / Enqueue(envelope)
    Ledger->>Ops: apply(plan, guard=REQUIRED, criticalWrite=true)
    Ops->>Ops: 一次原子: 验 version + 写计数/任务记录
    Ops->>Q: XADD envelope（与计数同一步完成）
    Ops-->>Ledger: ApplyResult(version, sequence)
    Ledger-->>Fork: TaskRef(taskId, sequence)
    Fork-->>App: 返回 TaskRef(消息已可见、pending 已涨)
    Fork-xSup: 同进程同步信号: ready 0→1(触发需求评估, §5.2)
    Note over Fork,Sup: 本地模式 submit 直接触发上图该信号;<br/>分布式里跨进程时由对账轮询发现
```

`TaskEngine` 上还有两个**单任务便捷方法**。它们不是新的执行模型，只是 fork/join 的简写：

```java
public interface TaskEngine extends AutoCloseable {
    <R> Fork<R> fork(ForkOptions options);
    Fork<?> attach(ForkId forkId);   // 扩展项，v2.0 不实现

    <I, O> TaskRef dispatch(TaskType<I, O> type, I input);          // fork + submit + seal，不等待
    <I, O> O call(TaskType<I, O> type, I input, Duration timeout);   // 同上 + join + 唯一结果
}
```

| 方法 | 语义 | 是否阻塞 |
|---|---|---|
| `fork.submit(...)` | 向一个仍 OPEN 的 fork 投放分支 | 否 |
| `engine.dispatch(...)` | 单任务 fork，提交后立即 seal，不关心结果 | 否 |
| `engine.call(...)` | 单任务 fork，提交、seal、join、要求成功并取唯一结果 | 是 |

`call` 阻塞的是**调用者所在的槽**（例如编排任务的槽），不是被调用 engine 的 worker 槽。
因此“每步一个 engine、每步独立并发”的同步流水线可以用 `engine.call` 串起来
（见  Q2）；不需要占槽的自动续链见可选的
`12-pipeline-and-chain.md`。

### 3.3 seal

- 幂等：重复 seal 无副作用。
- 语义：关闭 fork 边界，之后不再接受 submit。
- 如果 seal 时 pending 已经为 0，立即 settle。
- 与并发 submit 互斥：`submit` 与 `seal` 在同一 `apply` 内串行判定状态，先到者生效——submit 先赢则 seal 只关门（`SEALED`），seal 先赢则 submit 抛 `ForkClosedException`。不存在“判定完 pending=0 后又被 submit 插进来”的窗口（见 `docs/13` §3）。

### 3.4 join

- `join()` 默认**自动 seal**（`JoinOptions.autoSeal=true`）。这避免了空批次轮询猜测：join 一旦开始，边界就确定了。
- 等待直到 `pending == 0` 或失败策略/超时触发。
- **可重复**：fork 在 retention 内保留状态和结果，可以多次 join，多个等待者并行 join。
- 超时返回**部分结果**：`JoinState.TIMED_OUT` + `pending` 计数；之后还可以再次 join。
- retention 自 fork 终态（`DONE`/`CANCELLED`，即 settle 时刻）起算；过期整组删除，之后 join 返回 `EXPIRED`。未 settle 的 fork 不按此删除（任务还可能在跑），靠创建起始上限/告警防泄漏。`DONE` 只代表 fork 终态：retention 内 task 记录保留完整，不单独删。
- 空 fork：seal + join 立即返回 `COMPLETED`，不等待。

`JoinOptions`：

```java
public record JoinOptions(
        FailureMode failureMode,  // FAIL_FAST（默认）| WAIT_ALL
        boolean autoSeal,         // 默认 true
        boolean cancelOnTimeout,  // 默认 false
        boolean includeLinked
) {}
```

`JoinResult`：

```java
public record JoinResult<R>(
        ForkId forkId,
        JoinState state,               // COMPLETED | COMPLETED_WITH_FAILURES | CANCELLED | TIMED_OUT | EXPIRED
        List<TaskResult<R>> results,   // 按 sequence 排序
        List<TaskFailure> failures,
        List<TaskId> cancelled,
        long pending,
        Duration elapsed
) {
    public boolean succeeded();
    public JoinResult<R> requireAllSucceeded();   // 有失败则抛 TaskFailedException
    public <T> T gather(Function<List<R>, T> merger);
}
```

`FAIL_FAST` 是默认（用户定案）：在**任一 task 进入终态失败**（fatal 或可重试异常耗尽 `maxAttempts` 进 DLQ）的那一刻立即返回当前快照（`state=COMPLETED_WITH_FAILURES`、`pending` 可能 >0）——单次可重试异常（还没耗尽）不触发。其余任务继续跑、不自动取消，`cancelOnTimeout=false`，是否 `cancel()` 由调用方决定。`WAIT_ALL` 为可选：收集全部失败等全部终态再返回，需要完整失败画像时开。

### 3.5 结果

```java
public record TaskResult<R>(
        TaskId taskId, String type, long sequence, int attempts,
        R value, Instant startedAt, Instant finishedAt) {}

public record TaskFailure(
        TaskId taskId, String type, int attempts,
        TaskState state, TaskError error, Instant failedAt) {}
```

- 结果按 `sequence` 排序后再交给 `gather`，聚合是确定性的。
- 结果不是流：v2.0 一次性读取；流式结果留给后续 `ResultSink` 扩展。
- `AGGREGATE` 的存储与取回：每次成功在 `onSucceed` 的同一 plan 内 `AppendResult(sequence, typeId, bytes)` 落进结果存储（Redis results 列表 / JDBC `iw_result` 行）；`join` 在终态或超时快照后经 `results(fork, afterSequence, limit)` 分页读回，逐条按其 `TaskType.resultType` 解码、按 `sequence`（提交顺序）排序成列表。子 fork 结果默认不混入（§3.6）。总量靠 `maxResultBytes`/`maxTasks`/retention 控，超大批量拆 chunk（见 `docs/13` §7）。

### 3.6 链接子 fork（结构化 fork）【扩展预留，v2.0 不实现】

> 本节为扩展设计存档：v2.0 核心不实现 `forkChild`/`Fork.link`，`pending` 只计 task 不计 link 义务，取消不做子树递归。原因见 （pipeline 优先、复杂度与收益不成比例）。启用时再按本节语义实现。

两种方式：

1. handler 内 `ctx.forkChild(options)`：创建子 fork，并在**当前 fork** 上增加一个 link 义务。
2. 外部 `parent.link(child)`：两个 fork 都必须在同一 engine（v2.0）。

语义：

- link 使父 fork 的 `pending` 加 1；子 fork settle 时减 1。
- 因此父 join 自动等待所有链接子 fork，无需轮询，也无需“链式 pool”特殊类型。
- 父取消默认递归取消子（`LinkOptions.propagateCancel=true`）。
- 子 fork 的失败默认**不**自动让父失败，只作为 link 完成；父的 JoinResult 通过
  `linkedFailures` 暴露。需要“子失败即父失败”时使用 `LinkOptions.failParentOnChildFailure`。
- 子结果默认不合并进父结果（避免隐式大内存）；`includeLinkedResults=true` 时按
  fork 层级返回。
- 跨 engine 的依赖不由 link 承担：handler 可以 submit 到另一个 engine，调用方分别 join；
  或者使用一个编排任务显式等待。
- “当前任务终态后自动派发下一阶段”不由 link 承担，由可选的 pipeline 模块提供：
  链实例就是一个 chain fork，下一级入队与当前终态在同一个 `apply(plan)` 落盘；
  同存储模式要求各 stage 共享同一个 `TaskBackendOps` 存储，跨服务走 outbox 二期。
  见 `12-pipeline-and-chain.md`。

### 3.7 状态机

Fork：

```
                 submit / link
                       |
   create --> OPEN ----+---- seal ----> SEALED ---- pending == 0 ----> DONE
               |                         |
               |                         |
               +---------- cancel ------+-----> CANCELLED
                                                  |
                                    retention 到期 --> EXPIRED（记录可删除）
```

- 状态只前进，不后退。
- `DONE` 与 `CANCELLED` 都是终态；`DONE` 可能带失败计数。
- `pending` 是义务计数：任务（含重试中的任务）+ link（v2.0 只计任务）。重试不减少 pending；
  终态（成功/失败/取消/死信）才减少。

Task：

```
                 claim
   QUEUED ----------------> RUNNING ---- success ----> SUCCEEDED
     ^                        |
     |                        +-- retryable & attempts left --> QUEUED（延迟，attempt+1）
     |                        |
     +-- cancel -------------+-- fatal / attempts exhausted --> FAILED / DEAD_LETTERED
                              |
                              +-- cancel --> CANCELLED
```

- 每次转换都必须**幂等**，并带 `attempt` fencing：旧 attempt 的完成结果必须被忽略。
- 终态之后不允许再执行（claim/start 时检查 ledger）。

### 3.8 取消

- `fork.cancel()`（fork 级）：fork 立即置 `CANCELLED`（终态，不等 pending 归零），同一 plan 内把队列中未开始的任务批量置 `CANCELLED` 并结清计数，运行中的任务打 `cancelRequested` 并 best-effort 中断。
- `TaskHandle.cancel()` / `engine.cancel(forkId, taskId)`（task 级）：只取消单个任务；未开始则同理置终态结清，运行中只打 `cancelRequested`，`pending` 在它真正落终态时才减。
- 不等待已经产生的副作用；`JoinResult` 返回已完成的成功结果和取消列表。
- 终态 first-writer-wins：取消之后才完成的成功结果**不写入结果、不增加计数**，
  消息直接 ack；取消前已成功的结果保留。
- `awaitQuiescence(timeout)`（可选）用于运维等待清理完成；不阻塞 join 返回。

### 3.9 超时与租约

- **Lease/visibility timeout**：崩溃检测，不是业务超时。
- **Deadline/timeout**：业务超时，记录在 envelope 中；到期时中断 handler，
  按重试策略处理。
- 长任务由运行时自动续租；worker 崩溃后续租停止，消息在 visibility 到期后被 reclaim。
- attempt fencing 保证：被 reclaim 后，原 worker 迟到的结果不会污染 ledger。

### 3.10 重试

- `RetryPolicy` 默认属于 TaskType（代码）；单任务覆盖按 §3.2 解析链定死进 envelope，worker 执行失败时按信封里的策略算次数与退避。
- 退避：指数 + jitter，`attempt` 从 1 开始，`maxAttempts` 包含首次执行。
- 重试由 `ForkLedger.onRetry` 的 plan 写入 `visibleAt` 并在同一 `apply` 落延迟副本，不阻塞 worker；显式延迟任务
  使用 `DelayScheduler`，最终都落到 `TaskBackendOps.schedule`。延迟副本持久化在 ledger 侧，不依赖进程内定时器；无 scheduler 节点时到期副本不前进。
- 超过 `maxAttempts`：`FAILED`，可选写入死信队列（默认写）。
- 重试任务仍计入 fork 的 pending，因此 join 不会在重试窗口里“假空闲”。

### 3.11 路由：多 engine 分发（RoutedEngine）

`Composite` 场景（大小任务分流）由 core 的路由门面承担：`RoutedEngine` 按
**按 TaskType 注册、注册顺序 first-match** 的 `RoutePredicate`，把 submit 分发到
目标 `TaskEngine`，无命中走必填的 fallback engine；规则抛异常则提交快速失败，不降级乱投。
路由器不拥有 engine、不启线程；每个目标 engine 保持自己的 queue/并发/spawn 模式。
目标 engine 数量不限于两个（大小分流只是示例），可按规则挂任意多个档位。
每条规则必须有稳定 `ruleId`；路由只在提交时评估一次，`RouteDecision{ruleId, targetQueue}`
随任务写入 envelope 并在同一次 `apply` 中落进 ledger（重试/reclaim 不重新评估），
并通过 `TaskRef`/`JoinResult` 可查，`router.explain(...)` 可复现判定。
facade 提供 `dispatch`/`call`/`explain` 与 `fork(...)`：后者返回聚合 `RoutedFork`，每次 submit 单独路由、在目标 engine 上懒建子 fork（决策照上述入账），`seal` 扇出到全部子 fork，`join` 等全部子 fork 并按路由器级提交序合并 results/failures/cancelled（状态优先级 EXPIRED > CANCELLED > TIMED_OUT > COMPLETED_WITH_FAILURES > COMPLETED；`failureMode` 传给各子 fork，但不缩短聚合等待）。聚合句柄的 id 不是 ledger fork id。无跨 engine 原子性：批量提交中途崩溃可能已提交的在跑、其余丢失，仅靠 `TaskOptions.idempotencyKey` 兜底。


**一引擎一 type（默认约定）**：默认引擎恰服务一个 task type，构造时强制。槽位、优先级与 claim 顺序都是队列全局的，多个 type 同引擎会让一类饿死另一类且无公平机制可挡；隔离靠拓扑保证（每 type 一个引擎/队列，经路由或 outbox relay 定向组合）。带 per-type 槽位保留的多 type 引擎变体留待以后扩展。

## 4. SPI 分层

v2 的 backend 分两级：任务级只有一个接口 `TaskBackendOps`（必选），worker 级另有 `WorkerBackendOps`（接口必备，本地默认实现内置；见 §4.7）。

core 里保留四个语义接口 `TaskBroker` / `ForkLedger` / `DelayScheduler` / `SignalBus`，
它们各有一个**共享的标准实现**，把语义翻译成 `TaskBackendOps` 调用：

```
Worker / Fork / Join
        │
        ├── StandardTaskBroker        ─┐
        ├── StandardForkLedger         │
        ├── StandardDelayScheduler     ├──> TaskBackendOps
        └── StandardSignalBus         ─┘
                                            ▲
                              LocalTaskBackendOps / RedisTaskBackendOps / JdbcTaskBackendOps
```

- `StandardForkLedger` 是唯一的 fork/join 状态机（`LedgerPolicy`）。
- 四个接口用于代码分工、测试和诊断，**不是每个 backend 各写一套**。
- 新 backend 作者只需要实现 `TaskBackendOps`，然后由 `StandardEngineBackend.of(ops)` 组装。

```java
public interface EngineBackend extends AutoCloseable {
    TaskBackendOps ops();
    WorkerBackendOps workers();

    TaskBroker broker();
    ForkLedger ledger();
    DelayScheduler scheduler();
    SignalBus signals();

    BackendCapabilities capabilities();
}
```

### 4.0 TaskBackendOps（唯一后端 SPI）

```java
public interface TaskBackendOps extends AutoCloseable {
    // 投递
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);
    void ack(Delivery delivery);
    void nack(Delivery delivery, NackAction action);

    // 状态（投影读：转换路径只取 fork 头 + 本步 task；全量仅 status/join 收尾）
    ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection);
    default ForkSnapshot snapshot(ForkId fork) {
        return snapshot(fork, SnapshotProjection.full());
    }
    ApplyResult apply(TransitionPlan plan) throws ConflictException;
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);

    // 延迟与唤醒（可选能力，默认轮询/no-op）
    void schedule(DelayedEnvelope envelope, Instant dueAt);
    default Subscription watch(String channel, Consumer<String> listener) {
        return Subscription.NOOP;
    }
    default void publish(String channel, String event) {}

    BackendCapabilities capabilities();
}
```

投影参数（`tasks`/`idempotencyKeys` 为 `null` 表示全部任务，空集合表示不读 task 记录；转换路径禁止默认全量）：

```java
public record SnapshotProjection(
        Set<TaskId> tasks, Set<String> idempotencyKeys, boolean includeChildren) {
    public static SnapshotProjection forkOnly() { return new SnapshotProjection(Set.of(), Set.of(), false); }
    public static SnapshotProjection task(TaskId id) { return new SnapshotProjection(Set.of(id), Set.of(), false); }
    public static SnapshotProjection full() { return new SnapshotProjection(null, null, true); }
}
```

快照与 task 记录的形状（task hash 在代码里就是它，见 `docs/13` §1）：

```java
public enum TaskState { QUEUED, RUNNING, READY, SUCCEEDED, FAILED, CANCELLED, DEAD_LETTERED }

public record TaskRecord(
        TaskId taskId, TaskState state, int attempt, long sequence,
        String typeId, String idempotencyKey,           // 判断键成分
        TaskError error, Instant visibleAt,
        String owner, Instant startedAt, Instant finishedAt) {}

public record ForkSnapshot(
        ForkId forkId, long version, ForkState state,
        long submitted, long pending, long succeeded, long failed, long cancelled, long links,
        long nextSequence, int maxTasks, ResultMode resultMode,
        Instant createdAt, Instant settledAt, ForkId parent,
        Map<TaskId, TaskRecord> tasks,                  // 投影子集（full 时为全部）
        Set<ForkId> children) {}                        // includeChildren 时才有
```

`TransitionPlan` 是 core 已经计算好的原子迁移，不包含业务决策：

```java
public record TransitionPlan(
        ForkId fork,
        long expectedVersion,
        VersionGuard guard,          // REQUIRED=版本校验；SKIP=免校验（完成类）
        boolean criticalWrite,       // 含 Enqueue/seal 的写：后端按配置做副本确认（Redis WAIT，默认等 1）
        long sequence,
        List<Mutation> mutations
) {}

public enum VersionGuard { REQUIRED, SKIP }

public sealed interface Mutation {
    record CreateFork(ForkSpec spec) implements Mutation {}
    record Enqueue(Envelope envelope) implements Mutation {}
    record SetTask(TaskId task, TaskState state, int attempt, TaskError error,
                   Instant visibleAt, Instant finishedAt, String owner,
                   Instant startedAt, boolean cancelRequested) implements Mutation {}
    record ScheduleDelayed(Envelope envelope, Instant dueAt) implements Mutation {}
    record AppendResult(long sequence, TaskId task, Object result) implements Mutation {}
    record UpdateFork(ForkState state, long pendingDelta, long succeededDelta,
                      long failedDelta, long cancelledDelta, long submittedDelta,
                      long linksDelta, Instant settledAt) implements Mutation {}
    record WriteDeadLetter(Envelope envelope, TaskError error) implements Mutation {}
    record LinkChild(ForkId child) implements Mutation {}   // 扩展期启用，本期不产出该 mutation
    record CancelSubtree(TaskError reason) implements Mutation {}
}
```

```java
public record ApplyResult(long version, long sequence) {}

public record Completion(Delivery delivery) {}
```

`LedgerPolicy` 是 core 内部的纯函数：输入 `ForkSnapshot` 和事件，输出
`TransitionPlan`。它不依赖任何 backend 类型。

契约：

- `apply` 必须原子应用整个 plan。**版本校验按转换分工（解高并发冲突，见 `docs/13` §5）**：结构性转换（create/submit/seal/link/fork.cancel，`guard=REQUIRED`）校验 `expectedVersion`，不匹配抛 `ConflictException`，`StandardForkLedger` 重新投影快照、重算 plan（有限次 + 抖动退避）；完成类转换（onStart/onSucceed/onRetry/onFail 及单任务 cancel，`guard=SKIP`）不比对 fork version——其正确性由 apply 内部重新校验保证：attempt fencing、终态检查、计数原子增量（`pendingDelta` 等）、settle 在增量之后同脚本判定，前置条件不满足返回领域结果（`STALE`/`DUPLICATE`/`SKIP_*`）而非冲突异常。`version` 仍在每次成功 apply 时递增（保持结构转换的 CAS 连续性），指标 `worker.apply.conflicts` 只对 REQUIRED 计数。
- **version 的递增规则**：每次 `apply` 成功后 fork 的 `version` +1（`SKIP` 计划同样递增，只免比较）；失败 apply 不递增。纯投递动作（claim/renew/ack、延迟提升）不改变 version。仅 `REQUIRED` 计划拿旧 `expectedVersion` 撞上已递增的版本时才需重读重算（见 `docs/13` §5）。
- **snapshot 默认投影读，不读全量 tasks**：`LedgerPolicy` 每步只需 fork 计数/状态 + 本步涉及的 task 记录，backend 按投影返回（全量快照仅 `status()`/join 收尾用）。大 fork 下全量读是 O(n)/步，禁止作为状态转换的默认路径（见 `docs/13` §4）。
- 未知 fork 的 `snapshot` 返回 `version=0` 的空 OPEN 快照；首次 `apply` 的 plan
  包含 `CreateFork`，由 backend 创建 fork 记录。`createOrGet` 也走同一路径。
- `sequence` 由 `LedgerPolicy` 从快照的 `nextSequence` 分配并写入 plan；
  `onSubmit`/`onSucceed` 的返回顺序以它为准，`apply` 不再自行猜测。
- `submit` 的 `pending++` 与入队（`Enqueue`）在同一个 plan 内，不允许分两次。
- `complete` 的终态、结果、计数、settle 在同一个 plan 内。
- `retry` 的 `visibleAt` 与 attempt/error 在同一个 plan 内。
- `fail` 的终态、DLQ、计数在同一个 plan 内。
- `claim` 是唯一获取执行权的入口；租约、attempt、renew/reclaim 由 backend 实现。
- 生命周期钩子在 `complete/retry/fail` 落盘之后、`ack` 之前执行。

### 4.0.1 标准实现

| core 组件 | 职责 |
|---|---|
| `StandardTaskBroker` | `claim/renew/ack/nack` 直接委托 `TaskBackendOps` |
| `StandardForkLedger` | 读 `snapshot` → `LedgerPolicy` 计算 plan → `apply`；冲突重试 |
| `StandardDelayScheduler` | 委托 `TaskBackendOps.schedule`；用于显式延迟任务 |
| `StandardSignalBus` | 委托 `watch/publish`；不支持时退化为轮询 |

```java
final class StandardTaskBroker implements TaskBroker {
    private final TaskBackendOps ops;

    public Delivery claim(ClaimRequest request) { return ops.claim(request); }
    public void renew(Delivery delivery) { ops.renew(delivery); }
    public void discard(Delivery delivery) { ops.ack(delivery); }
    public void complete(Completion completion) { ops.ack(completion.delivery()); }
    public void nack(Delivery delivery, NackAction action) { ops.nack(delivery, action); }
}
```

```java
final class StandardForkLedger implements ForkLedger {
    private final TaskBackendOps ops;
    private final LedgerPolicy policy;

    public long onSubmit(ForkId fork, Envelope envelope) {
        return retryOnConflict(() -> {
            ForkSnapshot s = ops.snapshot(fork, projectionFor(event));  // 投影读：fork 头 + 本步 task
            TransitionPlan plan = policy.planSubmit(s, envelope);
            return ops.apply(plan).sequence();
        });
    }

    // onStart/onSucceed/onRetry/onFail/seal/cancel/link 同理：
    // snapshot -> policy.planXxx -> apply -> Completion
}
```

> 实现一个“分布式后端” = 实现一个 `TaskBackendOps`。
> 例如 Redis = `RedisTaskBackendOps`，SQL = `JdbcTaskBackendOps`，local = `LocalTaskBackendOps`。
> 不需要 `RedisTaskBroker` / `RedisForkLedger` / `JdbcTaskBroker` 这类按后端复制的四组件。
> 只换 broker（如 Kafka）而把状态留在别处，会失去 submit/complete 的原子边界，
> 仍然需要 outbox 或把状态和投递放在同一个 backend 内。

### 4.1 TaskBroker

```java
public record Delivery(Envelope envelope, String deliveryId, int deliveryCount, String consumerId) {
    /** Effective attempt for fencing: newer of envelope attempt and delivery count. */
    public int effectiveAttempt() { return Math.max(envelope.attempt(), deliveryCount); }
}

public interface TaskBroker extends AutoCloseable {
    Delivery claim(ClaimRequest request) throws InterruptedException;
    void renew(Delivery delivery);
    void discard(Delivery delivery);   // SKIP 弃投递：已处置完毕、无需再投
    void complete(Completion completion); // 正常收尾：清投递登记（底层 ops.ack）
    void nack(Delivery delivery, NackAction action);
    BrokerStatus status();
}

public record BrokerStatus(
        String queue, long ready, long inFlight, long delayed, long deadLetters) {}
```

`BrokerStatus` 是 **broker 侧**的队列数字（待取数/在途数/延迟数/死信数），不是 fork/task 状态——
后者归 `ForkLedger.snapshot()/status()`；对外的 `EngineStatus` 把两者与 worker 数聚合。

契约：

- **拉取模型，不是 listener/subscribe**：worker 主动 `claim`，broker 不回调业务代码；
  订阅/广播只用于 `SignalBus`（join 唤醒、取消）。
- `claim` 是 **at-least-once**：可能重复投递。
- 命名：`discard(Delivery)` 与 `complete(Completion)` 刻意不用同名 `ack` 重载。前者是 `onStart` 判定 `SKIP_*` 后的弃投递（不执行、直接清投递登记），不是 onStart 本身；后者是 ledger 已写终态/延迟副本、钩子跑完后的收尾清理（即从 processing 移除）。底层 `TaskBackendOps.ack(Delivery)` 只有一个、语义统一为“清投递登记”，不改名。
- `ack` 之后不再投递（在正常故障模型下）。
- `nack(RETRY, delay)` 必须先把消息变成持久延迟副本，才能丢弃当前投递；
  `nack(DEAD_LETTER)` 必须落盘死信。
- `renew` 延长租约；不调用则租约到期后可被 reclaim。
- **提交不经过 broker**：`ledger.onSubmit` 的 plan 包含 `Enqueue`，保证 pending++ 与
  入队原子。broker 只负责领取和 ack。
- **不变量**：broker 中的消息与 ledger 的 pending 计数不能长期不一致。
  终态任务的消息可以安全丢弃。
- **调用方只有三类**：worker 循环（`claim`/`ack`）、后台 renewer（`renew`）、状态/需求观察者（`status`）；producer 提交与 handler 代码都不直接调用 broker。重试/终局失败走 ledger 计划后 `ack`，主路径不经 `nack`。

### 4.2 ForkLedger

权威状态机，即 v2 的**任务管理组件**。

**Ledger（数据）长什么样**——每个 fork 在账本里有三部分，物理形态见 `02` §2 / `03` §2：

```
Ledger(forkId)
├── Fork 头: state / version / submitted/pending/succeeded/failed/cancelled/links 计数
│            nextSequence / maxTasks / resultMode / retention 到期时间 / parent·children
├── Task 记录 ×N: 每条 task 一行（state/attempt/sequence/typeId/幂等键/error/visibleAt/owner/起止时刻）
│            只存状态、不存 payload（payload 在 broker 的信封里）
└── Results: 每条成功结果一行带 sequence（NONE 模式为空）
```

**三者的分工（同名三层）**：数据层是 **Ledger** 本身；**`ForkLedger` 接口 + `StandardForkLedger`** 是记账窗口
（`onSubmit/onStart/onSucceed/onRetry/onFail/seal/cancel`，先投影读、再算 plan、再 `apply`）；
**`LedgerPolicy`** 是窗口里的纯函数规则手册（快照+事件 → plan，无 IO）。窗口与手册都在 core、只写一份；
backend 只提供 `snapshot/apply/results` 落盘（Redis hash/list、JDBC 表、本地 map）。
fork 级与 task 级同属一本账、同一 `apply` 原子更新，这是不可拆成两个组件的原因。
在途（谁领走、租约）属于 `TaskBroker` 的投递状态，不在此重复管理。

具体实现调用链（任一转换皆同构，图中以提交+完成为例）：

```mermaid
sequenceDiagram
    participant C as Fork / Worker 调用方
    participant L as StandardForkLedger
    participant P as LedgerPolicy
    participant O as TaskBackendOps
    participant S as Ledger 存储
    C->>L: onSubmit / onSucceed / onRetry / onFail
    L->>O: snapshot(fork, 投影)
    O->>S: 读 fork 头 + 本步 task 记录
    S-->>O: 记录
    O-->>L: ForkSnapshot
    L->>P: 输入快照 + 事件
    P-->>L: TransitionPlan 或 SKIP/STALE 判定
    alt 有 plan
        L->>O: apply(plan)
        O->>S: 一次原子执行全部 mutation
        S-->>O: ApplyResult(version)
        O-->>L: 同上
    end
    L-->>C: TaskRef / Completion / StartDecision
```

工作单位统一称 **Worker**（不称 loop：oneshot 的 Worker 只有一轮执行、没有常驻循环的语义），其内部执行骨架是 do-while（§5.1）。

```java
public interface ForkLedger {
    void createOrGet(ForkId id, ForkSpec spec);

    long onSubmit(ForkId fork, Envelope envelope) throws ForkClosedException;
    StartDecision onStart(Delivery delivery);
    Completion onSucceed(Delivery delivery, EncodedResult result);
    Completion onRetry(Delivery delivery, TaskError error, Instant dueAt);
    Completion onFail(Delivery delivery, TaskError error);

    void onCancel(ForkId fork, TaskId task, TaskError reason);
    boolean seal(ForkId fork);
    boolean cancel(ForkId fork, TaskError reason);
    void link(ForkId parent, ForkId child);   // 扩展项，本期保留签名存档

    ForkSnapshot snapshot(ForkId fork);   // 全量语义（status/join 收尾）；内部转换走投影 snapshot
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);
    Subscription subscribe(ForkId fork, Runnable onSettled);
}
```

契约：

- **ledger 存状态，不存 payload**：task 输入在 broker 的 envelope 里（重试时在
  延迟副本，失败时在 DLQ）；ledger 只存 fork/task 状态、计数和可选结果。
- `onSubmit` 的 plan 同时包含 `pending++` 和 `Enqueue`；二者必须原子。
- `onStart` 返回 `PROCEED / SKIP_TERMINAL / SKIP_STALE / SKIP_CANCELLED`；
  `PROCEED` 时同 plan 把 task 记录置 `RUNNING(attempt, owner=本实例key, startedAt)`——ledger 由此知道是谁在跑本条（broker 侧 PEL consumer 是同一信息的投递版）。worker 根据返回值决定执行还是 `discard`。
- `onSucceed/onRetry/onFail` 返回 `Completion`；worker 执行生命周期钩子后
  交给 `TaskBroker.complete(completion)`。
- `onSucceed` 必须在同一个 plan 内写终态、结果、`succeeded++`、`pending--`，
  并按需 settle。
- `onRetry` 在同一个 plan 内写 attempt/error 和 `visibleAt`；`pending` 不变。
- `onFail` 在同一个 plan 内写终态、DLQ、`pending--`，并按需 settle。
- `apply` 按 `expectedVersion` 做乐观并发；冲突时 `StandardForkLedger` 重读快照、
  重算 plan 并有限次重试。
- `subscribe` 只提供唤醒；等待者必须 **先订阅再读快照**，避免丢信号。
  不支持信号时退化为 `joinPollInterval` 轮询。
- **只用三个 TaskBackendOps 方法**：状态转换走 `snapshot + apply`，读结果走 `results`（signal 走可选的 `watch/publish`）；不使用 `claim/renew/ack/nack/schedule`——投递归 `TaskBroker`、显式延迟归 `DelayScheduler`（重试延迟副本在 `onRetry` 的 plan 内落盘）。
- 每步改哪些字段的逐步示例（2 任务 fork 全程）见 。

### 4.3 DelayScheduler

```java
public interface DelayScheduler extends AutoCloseable {
    void schedule(DelayedEnvelope envelope, Instant dueAt);
    long pending();
}
```

- 重试路径的 `visibleAt` 已包含在 `ForkLedger.onRetry` 的 plan 中；
- `DelayScheduler` 用于显式延迟任务、运维重放和需要独立延迟存储的后端；
- `StandardDelayScheduler` 委托 `TaskBackendOps.schedule`。

### 4.4 SignalBus

运行时内部的**唤醒通道**：只负责把"有事发生了"及时通知/叫醒在等的人，不承载任务、不存状态（权威永远是 ledger）。默认可 no-op 退化为纯轮询，只是唤醒延迟变大。

```java
public interface SignalBus extends AutoCloseable {
    Subscription subscribe(String channel, Consumer<String> listener);
    void publish(String channel, String event);
}
```

只用于唤醒和取消广播；**状态永远以 ledger 为准**。pub/sub 丢消息时靠 poll 兜底。
`StandardSignalBus` 委托 `TaskBackendOps.watch/publish`；默认 no-op。

**per-task 完成 publish 预留（publish 现在定、subscribe 后议）**：频道命名
`fork:<forkId>/task:<taskId>/settled`（payload 只带 taskId/state 小字段），由 backend 在
`apply` 落盘终态的同一点发出——Redis 在 Lua 脚本内 `PUBLISH`（与终态写入同脚本、订阅者读 ledger 必见终态）、
本地在锁外回调。订阅侧（`TaskHandle` 的 future map）不在 v2.0 首版承诺启用；
将来启用时复用同一频道与 `subscribe`，无需改后端接口。

### 4.5 Codec

```java
public interface Codec {
    String contentType();
    <T> byte[] encode(T value, Class<T> type);
    <T> T decode(byte[] bytes, Class<T> type);
}
```

### 4.6 Clock

显式注入 `Clock`，便于测试超时、TTL、退避；分布式节点间不假设时钟完全同步，
关键顺序由存储端原子操作保证。

### 4.7 WorkerBackendOps（worker 级后端）

任务级后端管任务，worker 级后端管“谁来跑任务”：启/停 worker、列举与统计 worker。
接口与 supervisor 的分工见 ；要点：

- `WorkerSpec` 只传数据（queue、kind、count、幂等键、labels、后端专属 config 如镜像/namespace），不传代码/线程对象。
- 实现三件套：`LocalWorkerBackendOps`（core 必做默认：开虚拟线程）、`K8sWorkerBackendOps`（可选模块 `task-engine-k8s`：建 Job / 增减 Deployment replica）、`NoOpWorkerBackendOps`（外部托管模式：`spawnSupported=false`，`EAGER` 期望须 fail-fast 或显式降级）。
- `WorkerSupervisor` 只做策略：按需求算期望数、调 `spawn/stop`、周期用 `list()` 对账 desired vs actual；执行细节（线程/Pod）全在 worker 后端。
- 安全：spawn 型实现只允许受信节点启用，最小 RBAC；禁止由任务消息隐式触发建 Job。
- **`K8sWorkerBackendOps` 落点**（fabric8，配置含 namespace 与模板）：`spawn(PERMANENT)` 与 `spawn(ONESHOT)` **同一provisioning形态：一张 Job = 一个 worker**（Pod 内部差别只在 loop 是否持续，见 §5.1），Job 名由 `idempotencyKey` 确定性生成（清洗+哈希后缀 ≤63 字符），已存在（`AlreadyExists`）直接返回既有 handle——spawn 重试幂等；如此单个 worker 的开关精确可控（删哪张 Job、停哪个 worker 都明确）。`stop` = 删该 Job（优雅终止靠 pod 生命周期先 drain，任务租约兜底）。既有 Deployment 增减 replica 不由本后端做（见下方缩容条）。`list/stats` = 按 label（`iw2-queue`/`iw2-kind`）列 Pod 并把 phase 映为 `STARTING/RUNNING`，常驻形态另读 Deployment status。K8s API 不可用时 spawn 抛后端异常，由 supervisor 退避后 reconcile 重试，不静默假装成功。
- **只在控制节点装**：装 `K8sWorkerBackendOps` 的是发号施令的节点（master/scaler engine）；worker Pod 与控制节点用**同一套 K8s 装配**（`K8sWorkerBackendOps`），只是 `role=WORKER` 时不再向集群 provision 新 worker；`LocalWorkerBackendOps` 只出现在纯本地模式（worker 与 engine 同 JVM、出生地是线程）。Pod 内的 Worker 跑完即主程序退出、线程连带终结，没有独立的“关线程”动作。oneshot Pod 启动程序以 `WORKER + LAZY + ONESHOT + JOB_BOOTSTRAP` 起 engine，claim 到空/超时即 drain 退出，Job 的 `backoffLimit=0`（Pod 重启不等于 task 重试，重试归 ledger）、`ttlSecondsAfterFinished` 自动清理。
- **回收与创建对称，都归 `WorkerBackendOps`**：`spawn` 新建 worker，`stop(handle)` 回收 worker（`GRACEFUL`=drain 后退出，`ABORT`=立即停、靠租约回收在途任务）。回收有两条路：① **supervisor 协调**：控制节点 decides 缩容时由后端执行 stop（本地关线程 / K8s 缩 replica 或删 Job）；② **worker 自毁**：oneshot worker 干完活自己 exit app（Pod 随之结束、Job 标记完成），无需任何 stop 调用，后端在 `list()` 对账时看到它自然消失。Pod 内部用什么线程模型是 worker 程序自己的事，不进该接口。
- **数量对账归后端**：`list()/stats()` 的实现来源由后端决定——K8s 数 Pod、本地数线程登记表、也可把计数账落共享存储（Redis）做跨副本原子预留；接口上都是 `WorkerBackendOps` 的 `list/stats`，supervisor 只调它核对，不直连 K8s/Redis 计数。
- **spawn 幂等与计数（定案）**：幂等键由 `hash(queue|kind|目标总数|期望代次)` 派生——同一次扩容意图的重试键不变（去重）、期望变化一代次+1换新键；`STARTING` 状态的 worker 计入实际数（防启动间隙重复超拉），但超过启动宽限（默认 2 分钟，可配）仍未就绪的按失败剔除出实际、告警并重新补拉（K8s 侧一并清掉卡死 Pod）。
- **能力按 kind 声明**：`WorkerBackendCapabilities` 须分别声明每种 kind 的 spawn/stop 支持。`K8sWorkerBackendOps` 两种 kind 都实现增与减：PERMANENT 以 Job-per-worker 形态建（Pod 内 loop 常驻），减即删对应 Job，开关精确到单个 worker，不依赖 Deployment replica 增减。
- **回收的对账**：无论哪条回收路径，supervisor 周期用 `list()` 核对已无该 worker 即视为已回收，desired 与 actual 的偏差在下一轮 reconcile 补齐——自毁退出是正常收敛，不是异常信号。
- **两种 kind 两套回收逻辑**：PERMANENT 是**主动式**——supervisor 决策缩容/退役时调 `stop`（本地关线程、K8s 不实现此路），对象常驻、需要被明确终结；ONESHOT 是**自毁式为主**——worker 干完一条/抽空即自己退出（线程终结或 Pod 完成），`stop` 只在叫停未开始的 spawn、ABORT 强停、清理卡死 handle 时介入。
- **外部 Deployment 形态的缩容不保证选到闲置 Pod**（库内 Job-per-worker 形态无此问题，见上）：Deployment 控制器挑哪个 Pod 终止不由我们控制，所以安全靠每个 Pod 的终止处理——收到 SIGTERM 后先 `pause` 停止领取、drain 完在途再退出（`terminationGracePeriodSeconds` 要大于 drain 宽限期）；来不及 drain 的被强杀在途任务走租约回收。需要"只缩闲置"时才另做按空闲态挑 handle 的优化。不用 StatefulSet 冒充定向缩容：它按序号从大到小确定性删除、Pod 名稳定可寻址，解决"缩哪一个"但不解决"是否闲置"，且每 Pod 一块 PVC 对无状态 worker（账在 Redis/JDBC）是纯浪费。

## 5. 运行时

### 全流程总览（Worker / Supervisor / EngineManager）

一条任务从提交到进程退出的完整链条（细节分见 5.1–5.3，此处为唯一全景，冲突以此为准）：

```
submit ──(apply 入队, ready 0→1)──► 本 engine supervisor 收到需求信号(同步/对账)
  └─ 操作前 list() 核对实际数 ──► WorkerBackendOps.spawn(WorkerSpec)
        本地: 开线程        K8s: 一 worker 一 Job
                                   │
        ┌──────────────────────────▼──────────────────────────┐
        │ Worker(统一 do-while, kind 只改 shouldContinue) │
        │ claim → onStart → handler → 落盘 → complete/discard │
        │ finally: WorkerLifecycle.onExit(handle, reason)     │
        └──────────────────────────┬──────────────────────────┘
                                   ▼ 回到 supervisor 决策:
              NORMAL/CRASH → 计数-1 → 再评估需求(有货补拉, 没货待机)
              RETIRED 且全部槽位归零+无在途 → quiescence 闩锁打开
                                   ▼
        EngineManager 聚合全部 engine 的闩锁 → closeAll → (exitWhenQuiesced 时)进程退出
```

职责只有五方，互不越界：

| 组件 | 管什么 | 不管什么 |
|---|---|---|
| `Worker` | claim→执行→落盘→清投递；`finally` 报自己退出 | 不关 engine、不决定补位 |
| WorkerLifecycle | 槽位生死事件（started/exit+reason） | 不承载任务代码 |
| `WorkerSupervisor`（per-engine） | 需求评估、spawn/stop 决策、计数对账与补位、quiescence 宣布 | 不跨 engine、不直连 K8s/Redis 计数（经后端 list） |
| `WorkerBackendOps` | worker 的出生与回收执行（线程/Pod）、`list/stats` 实际数 | 不决策期望数 |
| `EngineManager` | 多 engine 注册编排、闩锁聚合、退出决策、全生态状态视图、共享客户端持有 | 不碰单任务执行 |

### 5.1 Worker

每个并发槽一个虚拟线程。领取时序（一次 claim 到执行完的调用链；对应伪代码在下）：

```mermaid
sequenceDiagram
    participant W as Worker 槽位线程
    participant B as TaskBroker
    participant L as StandardForkLedger
    participant H as TaskHandler
    participant S as Supervisor
    loop do-while(shouldContinue)
        W->>B: claim(timeout)
        alt 没拿到(null)
            W->>W: PERMANENT 继续等 / ONESHOT 本轮结束
        else 拿到 Delivery
            W->>L: onStart(delivery)
            L->>L: 投影快照判定: 终态? 已取消? attempt 过期?
            alt SKIP_TERMINAL/SKIP_CANCELLED/SKIP_STALE
                L-->>W: SKIP
                W->>B: discard(delivery) 清投递
            else PROCEED
                L-->>W: PROCEED(同 plan 已置 RUNNING+owner)
                W->>W: 建 TaskContext + beforeExecute 钩子
                W->>H: handle(input, ctx) 执行中 renewer 在后台刷租约
                alt 返回成功
                    H-->>W: result
                    W->>L: onSucceed → onSuccess 钩子
                else 可重试异常
                    H-->>W: Retryable
                    W->>L: onRetry(状态+延迟副本) → onRetry 钩子
                else 终局失败
                    H-->>W: Fatal/耗尽
                    W->>L: onFail(终态+DLQ) → onFailure 钩子
                end
                L-->>W: Completion
                W->>B: complete(completion) 清投递登记
                W->>W: afterExecute 钩子
            end
        end
    end
    W-xS: finally: WorkerLifecycle.onExit(handle, reason)
    Note over S: NORMAL→补位或待机; RETIRED 且全归零→quiescence 闩锁
```

```java
// 统一骨架
try {
    do {
        if (paused) { parkBriefly(); }                 // 暂停只影响领取，不改变 kind 语义
        Delivery d = broker.claim(claimTimeout);       // 拿不到也算走完一轮迭代
        if (d != null) {
            if (ledger.onStart(d) != PROCEED) {
                broker.discard(d);                     // SKIP 三场景
            } else {
                try {
                    O result = handler.handle(decode(d), context);
                    Completion c = ledger.onSucceed(d, encode(result));
                    lifecycle.onSuccess(context, result);
                    broker.complete(c);
                } catch (RetryableTaskException e) {
                    Completion c = ledger.onRetry(d, errorOf(e), backoff);
                    lifecycle.onRetry(context, e, nextAttempt);
                    broker.complete(c);
                } catch (Throwable t) {
                    Completion c = ledger.onFail(d, errorOf(t));
                    lifecycle.onFailure(context, t);
                    broker.complete(c);
                }
            }
        }
    } while (shouldContinue());   // PERMANENT: !(retiring||stopping)；ONESHOT: 恒 false
} finally {
    workerLifecycle.onExit(handle, exitReason());      // 槽位一生一次的退出通知（§5.1 通知链）
}
```

关键顺序：

0. **claim 在前、onStart 在后，不可换位**：claim 是 broker 的物理领取（拿到哪条投递事先不知道，`onStart` 需要投递里的 taskId/attempt 才能查账判执行权）；执行权决定权在 ledger，拿到投递 ≠ 有权执行（可能已终态/被取消/旧 attempt）。
1. **先写 ledger 终态/延迟副本/DLQ，再 ack**；这一步由 `TaskBackendOps.apply` 保证原子。
2. 生命周期钩子在 `onSucceed/onRetry/onFail` 之后、`ack` 之前执行。
3. 如果 ack 丢失导致重投：`onStart` 看到终态/旧 attempt → `discard`，不重复执行。
4. 如果执行完成但 ledger 写失败：不 ack，消息重投，重试幂等。
5. `submit` 不单独调用 broker：`ledger.onSubmit` 的 plan 已包含入队。

Worker 的种类由创建它的请求决定、只体现在 `shouldContinue()`（见 §5.2）：

- `PERMANENT`：`shouldContinue = !(retiring || stopping)`——无限循环直到退役/停止，空闲时阻塞在 claim 上；
- `ONESHOT`：`shouldContinue = false`——do-while 只跑一轮：拿到投递就处理它（成功/重试/失败落盘后退出），
  拿不到（`claimTimeout` 内需求被别的槽位吃掉）也退出。是否再拉新槽位是 supervisor 按需求的决策，与本 Worker 无关。
进程级的一次性 worker（如 K8s Job）额外在 oneshot 退出后关闭 engine 并退出进程——这条自毁路径的归属在 worker 一侧：Worker 运行结束即线程终结（core 的 Worker 本身），本进程 supervisor 在无需求时不再 spawn（LAZY 收敛），最终由 app 入口/starter 的 runner 等到 quiescence 后 `close()` 退出进程；不经任何 `WorkerBackendOps.stop`，那只是控制侧的叫停手段。
通知链：spawn 时 supervisor 给每个槽位登记退出回调，Worker 线程 `finally` 中回调内部的 **WorkerLifecycle** 回调 `onWorkerExit(handle, reason)` 原子递减活跃计数——这是 worker 层（槽位一生一次）的生命周期事件，与 per-delivery 的 `TaskLifecycle.afterExecute`（每任务一次）分属两层、不混用；`reason` 至少区分 `NORMAL`（干完/抽空）/ `RETIRED`（退役 drain 完）/ `CRASHED`（异常死掉），supervisor 据此决定补位还是收敛；对外的投影是 `EngineEvent.WORKER_STARTED/WORKER_STOPPED`。正常槽位退出（未退役）只递减并按需求补位/待机，不触发任何收尾；仅当 engine 已进入 `retire()`/停止流程且活跃槽位归零、无在途投递时，supervisor 才完成 quiescence 闩锁（`awaitQuiescence` 返回），等在上面的 app 入口线程被唤醒并负责 `close()`——loop 线程自己不关 engine。进程入口的约定写法：`main` 不直接绑单个 engine，而是绑一个 **EngineManager**——它内部按注册表绑住各 engine 的 supervisor 聚合闩锁；全部 engine quiesced 后由 manager 统一 `close()` 并（配置开启时）递交进程退出，main 只需等待 manager。不是 supervisor 直接把进程关掉，也不是某个 Worker 触发的。跨进程场景（控制侧）无此回调，靠 `list()` 对账观察 Pod 消失。

### 5.2 并发与 WorkerSupervisor

线程/槽位的创建、存活和销毁由 engine 内部的 **WorkerSupervisor** 做**策略**（何时创建、要几个），具体启停/计数/列表执行走 `WorkerBackendOps`（本地开线程、K8s 增减副本或建 Job，见 §4.7）：它只管两件事：**何时创建槽位（spawn mode）** 和 **最多多少槽位（max slots）**。
**fork 不是 worker 池**：并发上限属于 engine（`maxSlots`），fork 只是批次边界、不另起线程池；父任务若同步等待子任务（`call`/子 fork `join`），父子**必须分属不同 engine**，否则父占满槽位等子、子抢不到槽位死锁。
至于创建出来的 worker 是哪种，由发起创建的请求决定，supervisor 不判断：

```java
public enum WorkerKind { PERMANENT, ONESHOT }

public enum SpawnMode { EAGER, LAZY }

```

三个设置（`EngineConfig`，见 §6）：

| 设置 | 含义 | 默认 |
|---|---|---|
| `defaultWorkerKind` | 自动创建（eager 初拉 / lazy 需求）时用的 Worker 种类 | `PERMANENT` |
| `spawnMode` | `EAGER`：`start()` 时按 `defaultWorkerKind` 拉满；`LAZY`：有需求信号时才创建 | `EAGER` |
| `maxSlots` | 本 engine 同时存活的 Worker 数上限（permanent 空闲槽 + oneshot 在飞槽合计）；`-1` 表示 unlimited | 必填（builder 的 `concurrency(n)` 是其别名） |

`Role`：

| Role | worker | 可 submit | 可 join |
|---|---|---|---|
| `FULL` | 是 | 是 | 是 |
| `PRODUCER` | 否 | 是 | 是 |
| `WORKER` | 是 | 是（handler 内派生） | 是 |

需求信号从哪里来：supervisor 坐在**控制侧 engine（主 producer/master）上**，与本地模式同理——本 engine 的 `submit` 入队后**同步触发**其 supervisor（同进程方法调用），这条主信号与后端无关（Redis/JDBC 都先走它）。多副本主 producer 时**各 replica 各有自己的 supervisor、各拉自己提交的量，不做广播**：操作前先经 `WorkerBackendOps.list()/stats()` 核对全局实际数（K8s 数 Pod、Redis 亦可把计数账记在后端、本地数线程表），缺口才 spawn——核对本身就是防重复超拉的闸。周期性读 ready 数轮询只作兜底对账（存量 backlog 由在岗 worker 自然 claim、容量不足时由对账补拉，supervisor 重启后靠它收敛），周期可放大。
注意需求按 **broker 里可领取的任务（ready）** 计、不是按 fork 计：a. 建 fork 本身不产生需求（ready 仍为 0，ledger 记录要到首次 submit 的 `CreateFork` 才落盘）；b. 第一次 submit 入队使 ready>0 的那一刻才是需求产生点。
**层级：per-engine 的控制侧组件**——每个 `TaskEngine` 有自己的 supervisor（管本 queue 的期望与对账），进程内多 engine 互不共享（无全局单例）；fork 只是被提交的批次，不另起 supervisor。worker-only 节点不运行集群级 supervisor，只按 bootstrap/EAGER 把本进程 Worker 跑起来（本地槽位补位是引擎内部行为）。
观察者本身不占槽位。supervisor 的职责除拉起外还有三件：**回收**（期望下降/`retire()`/关闭时 stop 并等消失）、**周期对账**（`list()` 核对实际并补位崩溃 worker；队列存量高于当前容量时按需求补拉——这只是正常的需求驱动，fork 句柄的 join 恢复仍归 attach 扩展）。**守上限**（`maxSlots` 与组合校验，spawn 前先核对）。
槽位退出后的决策：`onWorkerExit` 先递减活跃计数，再按当前状态分流——退役/停止中只检查 quiescence 条件（§5.1）；运行中则重新评估需求（读 ready 存量），有缺口就 spawn 补位、没有就待机（LAZY 归零）。跨进程时同一决策由控制侧周期对账触发，逻辑一致、通知源不同：K8s oneshot Pod 退出无回调，控制侧 `list()` 看到 Pod 消失/Job 完成即等价于一次退出事件。
显式请求（`engine.requestWorker(kind)`）用于
Job 引导等进程级场景。supervisor 周期用 `WorkerBackendOps.list()` 对账期望与实际（desired vs actual，默认周期 30s 可配），K8s 实现为最终一致。

worker 创建与回收：

```mermaid
flowchart TD
    subgraph Create["创建 spawn —— 控制侧 supervisor（主 producer）"]
        D1["需求: ready>0 或显式 requestWorker"]
        D2["先 list() 核对实际数, 算缺口"]
        D1 --> D2
        D2 -->|"本地/进程内"| T1["LocalWorkerBackendOps: 开线程(=一个 Worker 槽位)"]
        D2 -->|"K8s ONESHOT"| J1["K8sWorkerBackendOps: 建 Job(name 由幂等键派生)"]
        D2 -->|"K8s PERMANENT"| J2["K8sWorkerBackendOps: 建 Job(一 worker 一 Job, loop 常驻)"]
    end
    subgraph RecycleP["回收 PERMANENT —— 主动式(决策在主 producer)"]
        P1["期望下降 / retire() / engine 关闭"]
        P1 --> P2{"后端支持减?"}
        P2 -->|"Local: 关线程(drain 后终结)"| P3["stop(handle, GRACEFUL)"]
        P2 -->|"K8s: 暂不实现"| P4["只记期望下降, 实际不减<br/>靠 worker retire 自退 + 部署策略待定"]
        P3 --> P5["list() 确认消失 → 对账完成"]
    end
    subgraph RecycleO["回收 ONESHOT —— 自毁式(主 producer 不回收)"]
        O1["Worker 跑完一条/抽空 → 线程终结"]
        O1 --> O2["app 等 quiescence → close → 进程退出"]
        O2 --> O3["K8s: Pod Completed / Job 完成"]
        O3 --> O4["控制侧 list() 发现消失 = 回收完成<br/>有缺口再建新 Job"]
        OX["例外: stop=删 Job(强停叫停)<br/>在途靠租约回收"]
    end
    subgraph Exit["EngineManager 退出聚合"]
        E1["各 engine supervisor 宣布 quiescence"]
        E1 --> E2["manager 闩锁全开 → closeAll"]
        E2 --> E3{"exitWhenQuiesced 配置?"}
        E3 -->|"是"| E4["ExitHandler 退进程(main 返回)"]
        E3 -->|"否"| E5["仅完成闩锁, 进程生死归 app 自己"]
    end
    Create --> RecycleP
    Create --> RecycleO
    RecycleP --> Exit
    RecycleO --> Exit
```

显式请求（`engine.requestWorker(kind)`）用于
Job 引导等进程级场景。supervisor 周期用 `WorkerBackendOps.list()` 对账期望与实际（desired vs actual，默认周期 30s 可配），K8s 实现为最终一致。

组合校验（不满足则启动期 fail-fast）：

| 组合 | 结论 |
|---|---|
| `EAGER + maxSlots=-1` | 非法：不能预创建无限个槽位 |
| `EAGER + defaultWorkerKind=ONESHOT` | 非法：oneshot 槽位用完即退，预拉起的池子会迅速耗尽且无人 replenish；一次性进程请用 `LAZY + ONESHOT + JOB_BOOTSTRAP` 显式请求 |
| `LAZY + PERMANENT + maxSlots=-1` | 合法但告警：槽位只增不减，峰值决定常驻规模 |
| `LAZY + ONESHOT + maxSlots=-1` | 典型弹性临时池 |

扩缩策略：supervisor 本身**双向加减**（期望数可增可减、周期对账）；实际能否减由后端能力决定——库内 K8s 后端两种 kind 都可回收（删 Job 精确到单个 worker，见 §4.7）；只有外部 Deployment 托管形态下 PERMANENT 不由库缩减。`Local`（关线程）同样可回收。弹性策略启用时须配 drain 保障。

期望的算法与管理范围：期望数由队列存量持续计算得出（ready/inFlight/delayed 与上限、目标水位），不是外部消息——减触发于存量持续走低（带滞回/冷却防震荡）或显式事件（pause/retire/stop 把期望清零）。管理范围是**本 queue 的全部实际 worker**（经 `list()` 看到多少算多少，别副本拉的也算进 actual），不是仅自己 spawn 的；执行上通常只 stop 自己决策要停的对象。

退役中（`retire()` 后）：supervisor 不再补位 spawn，槽位干完在途自然退出，直到全部退出。

崩溃恢复：worker 线程异常退出时 supervisor 先回收计数（并以 `WorkerBackendOps.list()` 对账）；
`EAGER/PERMANENT` 立即补位，`LAZY` 在下一次需求信号时补位。
节点数扩缩由 `WorkerBackendOps` 实现决定（本地线程 / K8s 副本或 Job / 外部平台）；supervisor 只管期望与对账。

### 5.3 生命周期

- `start()`：校验 registry fingerprint，启动 supervisor（按 `spawnMode` 决定是否预拉起槽位）、scheduler/renewer。
- `pause()` / `resume()`：worker 不再 claim；队列不受影响（可逆，engine 仍活着）。
- `retire()`：**不可逆退役**——置退役状态后 supervisor 不再 spawn、worker 不再 claim 新任务，在途任务 drain 完槽位即退出；quiescence 的判定条件是 `retiring && 活跃槽位==0 && 在途投递==0`（缺一不算，正常槽位退出不触发它），条件满足时完成闩锁，由等待方（app 入口/starter runner）调 `close()` 收尾。等价于让常驻 worker 临时降级为 oneshot 行为，是滚动升级时旧版本 worker 的标准退场方式。与 `pause()` 区别：pause 可恢复且不退出，retire 不可逆且以退出为终点。
- `drain(timeout)`：stop intake，等待 queued + in-flight + delayed 归零；返回计数。
- `stop()` / `close()`：优雅关闭；超过 `shutdownGrace` 后中断。
- 强制关闭（`EngineConfig.abortOnClose`）：中断 worker；未 ack 的消息由租约回收。

`DrainResult` 报告 `queued / inFlight / delayed / openForks`，（三项分开报告，不合并为单一计数）。

**EngineManager（多 engine 编排层）**：`main` 约定的绑定对象不是单个 engine，而是一个由 app 显式构造的
`EngineManager`（非全局单例）——它聚合本进程全部 engine/supervisor，职责四件：`startAll()` 生命周期编排、
全部 engine 的 quiescence 聚合（`exitWhenQuiesced` 配置开时统一 close 并递交退出）、全生态状态聚合（各 engine 的
broker/ledger/worker 数汇总成一个状态视图供监控端点与指标用）、共享资源持有（同一 Redis/K8s 客户端连接池由它注入各 engine，
关闭时最后释放）。producer 与 worker 同一份代码、靠配置装配差异：app 只构造 manager 并注册 engine（或 manager 按配置构建），不被强制任何 main 写法。
**Spring 装配（v2.0 官方路径）**：`EngineManager` 由 starter 自动配置以 `@Bean` 形式成为容器单例（装配类在 starter 模块、core 无框架注解，领域类本身不带 Spring 注解）；普通用户**不需要编写 engine 本身**，只写 handler bean 与 `TaskType` bean 并在配置里声明 engine（queue/role/并发/后端）——starter 的自动配置按配置经 manager 构建各 `TaskEngine` bean、注入共享客户端，handler 类型集合按配置归属分发到对应 engine 的注册表。需要 exotic 装配的用户也可直接声明自己的 `@Bean TaskEngine`（经后端工厂如 `LocalTaskEngines` 手工构建、绑定后端），manager 检测到现成 bean 时收编而非重建。拿 engine 的方式两条：注入 manager 调 `manager.engine(name)`，或按限定符直接注入对应 `TaskEngine` bean。

### 5.4 启动校验

作用是**握手对齐 producer 与 worker 两侧的任务契约版本**：同一 queue 上，投递方认识的
typeId/codec 契约必须和消费方认识的完全一致，否则会在运行时才以未知 typeId/坏 payload
（poison 死信）的形式爆发。注意它对齐的是契约（类型集合+编解码+schema），不是应用代码版本——
handler 内部逻辑改了但契约没变，fingerprint 不变、允许直接滚动发。

- registry fingerprint 由两部分组成：**schema version**（payload 契约的迭代号，queue 级单值，契约不兼容变更时 +1；即前面说的 task version，codec 侧改名也可）与 **registry version**（worker 注册表版本：排序后的 typeId 集 + codec content type），与 `q:{queue}:meta` 中的值一致。注意此处的 worker version 是注册表快照版本，不是 worker 应用的发布版本号——纯逻辑变更不 bump。
- **meta 写入者是主 producer（定案）**：每 queue 指定一类 fingerprint 写入者（`EngineConfig.fingerprintWriter=true`，部署在主 producer 层；多副本同版本写同一指纹、天然幂等）。首次启动以其指纹 `HSETNX` 建立 meta；升级流程是**主 producer 先发布**——新版主 producer 启动时发现 meta 与自身指纹不一致且自己是写入者，就显式覆盖 meta 并记录告警（这是唯一允许的变更路径）。主 producer 多副本时写入者不做选主：同版本副本写同一指纹天然幂等；覆盖须带单调性护栏——仅当自身 schema version 大于 meta 记录的版本时才允许覆盖，防滚动发布期间旧副本重启把新指纹写回去。非写入者节点不一致一律 fail-fast。
- 不一致（非写入者）：fail-fast，并提示“滚动升级时主 producer 先行更新 meta、worker 经 retire 退场后替换”。
- 同一 consumer group 的节点必须使用相同 fingerprint。

## 6. 配置

```java
public record EngineConfig(
        String queue,
        String keyPrefix,                 // 默认 "iw2:"
        Role role,
        WorkerKind defaultWorkerKind, // 自动创建时用的种类；显式请求可覆盖
        SpawnMode spawnMode,              // EAGER | LAZY，supervisor 策略
        int maxSlots,                     // 同时存活的 Worker 上限；-1 = unlimited
        Duration claimTimeout,
        Duration visibilityTimeout,
        Duration shutdownGrace,
        Duration defaultForkRetention,
        Duration joinPollInterval,
        int maxPayloadBytes,
        long maxResultBytes,
        RetryPolicy defaultRetry,
        String consumerGroup,
        boolean schedulerEnabled,
        boolean fingerprintWriter   // 主 producer=true，本 queue 唯一可写 meta 指纹者
) {}
```

所有配置不可变（record + builder），构造后不可改。
builder 的 `concurrency(n)` 保留为 `maxSlots` 的别名；`maxSlots(-1)` 表示 unlimited，
仍受 §5.2 的组合校验约束。

## 7. 保证与非保证

**保证**

- Fork 只会 settle 在所有义务终结之后（取消是例外：取消立即终态）。
- join 幂等；相同 fork 的已成功结果不会改变。
- 任务成功/失败/取消最多记录一次终态（attempt fencing）。
- 至少一次执行；消息不会在“既没有终态记录、也没有持久副本”时被 ack。
- 本地与分布式适配器通过同一契约测试。

**不保证**

- exactly-once；
- 跨任务执行顺序（同一 fork 内也不保证；结果按 sequence 排序只是展示顺序）；
- 取消能停止不响应中断的代码；
- 时钟同步；
- fork 永不过期（retention 到期后 join 返回 `EXPIRED`）。

