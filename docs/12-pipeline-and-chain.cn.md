# 12 - Pipeline / 链式 Stage（可选模块）

> 定位：`task-engine-pipeline` 是 core 之上的可选模块，不是新的 pool 类型。
> 它解决的不是“数据怎么从 A 变到 B”（那是业务 mapper 的事），而是
> **上一阶段终态落盘后，谁来自动派发下一阶段、根 join 归谁管、失败归谁算**。

> **实现状态**：最小子集已落在 core 的 `chain.ChainedEngine` + `chain.ChainTypes.continuesTo`（stage→engine 映射负责入口派发；续链经 outbox 终态钩子登记、源引擎 relay 投到绑定目标引擎）。扇出由同一 stage 上组合多条续链表达（主链边 + 副作用通知边，装配时按类型绑目标引擎，见 `ChainedEngine.Builder.then`），并支持一对多映射（`ChainTypes.continuesToMany`：本阶段结果展开为下一阶段输入列表，每元素一个任务；空列表即无续链；`continuesTo` 是 1:1 简化版）。级联 join/cancel 已在 JVM 内落地（`ChainedEngine topology + Chain execution handles (start/join/gather/cancel)`：chain id 随续链条目传播、stage fork 经 delivery listener 登记、join 逐段等待、cancel 先销 pending 条目再取消已登记 fork）。`ChainedEngine` 本身可作为父链的一个 stage 引擎（实现 `TaskEngine` 门面 + 跨 stage 复合 Fork），从而把续链子树限定在一条分支内（例如只有 e2 分支持续到 e4）。另有集成声明路径，按层调用 builder：`stage(config, type)` 声明头层，`stage(config, type, fromPrevious)` 加单节点下一层，`stage(List<LayerEntry>)` 加并列层（每条 `LayerEntry` = config + type + 来自上一层的入边 mapper）——builder 内部装饰类型、经 `EngineFactory` 建引擎、建时绑边，该路径下用户无需预建引擎或手工绑目标。 Stage 统一声明为 `Stage{engine, type, nextEdges}`，边对象 `NextEdge{target, nextType, mapper}`（主链边与副作用通知边同一张图；mapper 返回 Iterable 即 1:N 展开）；`ChainTypes.stage(...)` 按同一边列表生成装饰类型，`ChainedEngine` 装配时绑边并校验。层条目也可以是预建引擎（`LayerEntry.prebuilt(engine, mapper)`，type 由引擎反推）——包括把一个嵌套 `ChainedEngine` 整条子链当作一条并列分支。下文完整 pipeline 模块（Stage 记录、后端持久化的跨进程链注册表、失败归属语义）仍为可选/未来项。

## 1. 什么时候用

适合：

- 一条数据按固定顺序走多个 stage；
- 每一步有独立队列、独立 worker 并发、可能在不同服务；
- 不希望 orchestrator handler 同步 `join` 下一阶段并占住 worker 槽；
- 需要整链的进度、失败归属、超时和取消可见性。

不适合：

- 整批 barrier（全部 A 完成后再统一处理 B）：用三个 fork 的方式，见
   Q2 方式一；
- 每条数据在 handler 内手动串 `call` 即可：本模块的价值就不大；
- 需要跨链 fan-in（多个上游汇合一个下游）：线性链不支持，见 §11。

## 2. 核心对象

```java
public record Stage<I, O>(
        String id,                 // pipeline 内唯一，如 "enrich"
        String queue,              // 目标 engine/队列
        TaskType<I, O> type
) {}

public record StageIO<I, O>(
        I input,
        O output,
        ChainContext ctx
) {}

public interface Transition<I, O, N> {
    /** 返回 0..n 个下一阶段输入：空 = 过滤，多个 = 扇出，单个 = 顺序传递。 */
    List<N> map(StageIO<I, O> io);
}

public record ChainContext(
        String pipelineId,
        String chainId,            // = 根 chain fork id
        String stageId,
        int stageIndex,
        TaskId taskId,
        int attempt,
        String parentTaskId,       // 扇出时指向上游任务
        Instant deadline,          // 可为 null
        Map<String, String> attributes
) {}
```

关键概念：

- **Chain fork**：每条链实例一个 fork。它从创建起就是 `SEALED` 状态，
  不接受外部 submit；pending 始终表示“在飞的 stage 任务数”。
  最后一个终态任务落盘时 pending 归零，fork settle。
- **Stage 任务**：链 fork 里的普通任务，`taskId = <stageId>#<branchSeq>`，
  通过 envelope 的 `queue` 投递到目标 stage 的队列。
- **Transition**：stage 成功后的转换函数，在 ledger 策略计算 plan 时执行。
  它必须确定性、纯函数（不做 I/O）；异常按该任务 fatal 失败处理。

## 3. 运行时模型（同存储模式）

前提：所有 stage 的队列共享同一个 `TaskBackendOps` 物理存储
（同一 Redis 实例/JDBC 库/单 JVM）。队列可以是不同逻辑队列、不同
consumer group、不同并发，但必须能被同一个 `apply(plan)` 原子覆盖。

```text
start(chain)
  -> CreateFork(SEALED, pending=1) + SetTask(stage0 QUEUED) + Enqueue(stage0)
stage_i 成功
  -> decode(O)
  -> Transition.map(StageIO) 得到 0..n 个下一阶段输入
  -> 一个 apply(plan) 原子落盘（见 §4）
stage_i 失败/重试
  -> 与普通任务相同：重试不减少 pending，终态才减少
最后一级成功
  -> AppendResult(final) + pending-- == 0 -> DONE
```

单个 item 的 fork 始终只有一个根，根 `join` 等待整条链而不是某一阶段。
扇出时同一 fork 内出现多个同级 stage 任务，fork 只在所有分支都终态后 settle。

## 4. 原子 continuation

stage 成功的 plan 是单个 `TransitionPlan`（目标 fork 就是 chain fork）：

```text
SetTask(current, SUCCEEDED, attempt)
[AppendResult(finalOutput)]                 // 仅最后一级
SetTask(next#1, QUEUED, branchSeq=...)      // 每个扇出任务一条
Enqueue(next#1 envelope)
SetTask(next#2, QUEUED) + Enqueue(next#2)
...
UpdateFork(succeeded+1, pending += (n - 1))  // n = 扇出数
[UpdateFork(DONE, settledAt)]                // n == 0 时可能 settle
```

由此得到的保证：

- 当前任务终态、下一阶段入队、pending 变化、settle 判定在同一个原子单元；
- worker 在 `apply` 成功之前不 ack；丢失 ack 后重投递会被 `onStart` fencing
  识别为已终态并直接 ack，不会重复派发下一阶段；
- 版本冲突时整单回滚，worker 不 ack，重投递后重新执行 handler + mapper。
  因此 **handler 和 mapper 都必须幂等、确定性**。

## 5. 启动与句柄

```java
PipelineRuntime runtime = PipelineRuntime.builder()
        .backend(sharedOps)                 // 所有 stage 队列共用同一存储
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

`start` 只做三件事：校验 pipeline 定义指纹、创建 chain fork、投递第一级任务。
它不在调用方线程执行任何 stage handler。

`ChainResult` 至少包含：最终输出列表（扇出时多条，按完成顺序写入、
join 时按 sequence 排序）、各 stage 的最终失败列表、整链状态
（`RUNNING | COMPLETED | COMPLETED_WITH_FAILURES | CANCELLED | TIMED_OUT`）、
deadline 与耗时。

## 6. 异构 builder（完整类型版）

每一级的输入/输出类型互不相同，级间由 `Transition` 转换：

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

- `then`：单输入转换，`Transition` 返回恰好 1 条（可内部包成 `List.of`）；
- `thenMany`：返回 `0..n` 条，0 条表示该分支终止于当前级；
- builder 在编译期追踪每一级的 `I/O` 类型，运行时再用 registry 的
  codec 类型做启动期校验。

## 7. 同类型简化 builder

当一条链的中间状态在各阶段形状基本一致时，用用户定义的 `S` 贯穿：

```java
ChainPipeline<OrderIn, OrderState, Receipt> chain =
        Chains.<OrderIn, OrderState, Receipt>builder("order.chain")
                .first(Stage.of("load", "orders-load", LOAD))        // OrderIn -> OrderState
                .stage(Stage.of("enrich", "orders-enrich", ENRICH)) // OrderState -> OrderState
                .stage(Stage.of("persist", "orders-persist", PERSIST))
                .last(Stage.of("finalize", "orders-final", FINALIZE)) // OrderState -> Receipt
                .build();
```

语义：

- 第一级产出 `S`，中间级输入/输出都是 `S`，最后一级产出业务最终输出 `O`；
- 级间转换是恒等映射：上一级输出的编码字节直接作为下一级输入；
- 这是异构模型的特化，不是另一套运行时；
- `S` 是**本 pipeline 私有**的类型，不是框架公共 Result。

对 `S` 的要求：

- 必须是不可变对象（record 为佳），stage 返回新实例，不做原地修改；
  本地 `DirectPayload` 模式下原地修改会污染重试与重放；
- 只放下游需要的字段，不要塞日志对象、临时句柄或无关参数；
- 跨服务时 `S` 是链路协议，要按版本演进（见 §10）。

## 8. 失败、重试、取消与超时

| 情况 | 语义 |
|---|---|
| stage handler 可重试异常 | 当前 stage 内部重试，链游标不前进，pending 不变 |
| stage handler fatal / 重试耗尽 | 该分支终止，写 DLQ；同级其他分支继续 |
| mapper 抛异常 | 视为当前任务 fatal：不派发下一级，写 DLQ（计为转换失败） |
| 扇出返回 0 条 | 该分支自然结束；若是最后一个在飞分支，整链 settle |
| 根 `cancel()` | chain fork 置 CANCELLED：排队中的 stage 任务 claim 时跳过，运行中的 best-effort 中断；迟到成功被 fencing 丢弃且**不再派发下一级** |
| deadline 到期 | 剩余时间沿链路继承；每一级超时取 `min(stageTimeout, remaining)` |

级失败的默认策略是 `FAIL_BRANCH`：只终止出错分支。需要“一级失败整链取消”时，
用 `FailurePolicy.FAIL_CHAIN`，在终态 plan 里同时取消同 fork 的其余排队任务。

## 9. 扇出、背压与配额

- 扇出条数由 `maxFanOut` 限制，超限按 mapper 失败处理；
- 整条链的任务总数受 chain fork 的 `maxTasks` 约束，超限在入队 plan 中判定；
- 每级队列相互独立，stage 间没有全局背压传递：上游快、下游慢时，
  积压落在下游队列，这正是本模块存在的意义；
- 若扇出产生大量分支又要求整批屏障，优先用方式一（每级批 fork），不要用本模块硬凑。

## 10. 跨服务模式（二期）

同一存储模式要求所有 stage 共用一个 `TaskBackendOps`。跨服务（不同存储）时：

```text
服务 A 的最后一级成功
  -> 同一 apply 内额外 Enqueue 一条本地 relay 任务（OutboxTask<I,O>）
  -> relay 至少一次地把 TransitionEvent 发给服务 B
  -> 服务 B 按 transitionId 去重后，在本地创建下一段 chain fork 继续执行
  -> 最终完成事件回传发起方，更新根 handle 状态
```

- 边界两侧的 terminal 与 outbox 任务在发起方存储内原子，不跨系统强一致；
- `transitionId = chainId + fromTaskId + version`，消费者按此幂等；
- 根 `join` 在跨服务模式下是最终一致的：状态经完成事件同步，不是强一致读；
- 本地段仍然使用 §3 的同存储原子 continuation。

二期才需要时再实现，接口（`PipelineHandle`）保持不变。

## 11. 不支持的场景

- 跨链 fan-in（多条链汇合后再继续）：需要额外的 join/barrier 组合层；
- 循环与动态改图：pipeline 定义不可变，变更走新版本 `pipelineId`；
- 阶段内部再套 batch barrier：那是 stage handler 自己的事，不进 pipeline 定义；
- exactly-once：handler、mapper、过渡事件消费者都按 at-least-once 设计。

## 12. 可观测性与安全

- 指标至少按 `pipelineId`/`stageId` 切分：启动数、完成数、失败数、
  每级耗时、扇出条数、转换失败数；
- 日志 MDC 带 `chainId/stageId/taskId`；链排障靠 `status()` 的 stage trail；
- mapper 是本地代码，属于可信边界；不要把外部不可信数据当代码执行；
- `ChainContext.attributes` 只传播显式 allow-list 的头（trace/tenant），
  默认不透传请求头和密钥；
- 每个 stage 的 payload/result 大小限制与普通任务一致。

## 14. 验收测试（conformance）

- 单链顺利走完全部 stage，最终输出正确，根 fork 只 settle 一次；
- handler 在 `apply` 后、ack 前崩溃：重投递不重复派发下一级；
- mapper 抛异常：整链按失败策略收敛，DLQ 含当前 stage 输出；
- 扇出 0/1/n、超 `maxFanOut`、整链超时、根取消（含运行中取消）；
- stage 内重试不重复推进游标；旧 attempt 的迟到成功被 fencing；
- 同类型 builder 与异构 builder 跑同一组链，结果一致；
- 跨服务模式下重复投递同一 `TransitionEvent` 只执行一次。

## 15. 待决

- pipeline 定义是否需要声明式注册（配置字符串 → 类型映射）还是只提供代码 builder；
- 批量启动（多条链一个总 handle）是否需要一个父 fork 做统一 join；
- 中间输出是否需要可审计留存（默认不存，靠 DLQ 与指标兜底）。
