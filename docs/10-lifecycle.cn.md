# 10 - 任务生命周期与扩展点

> 结论先说：**生命周期钩子保留，但要统一化、注册在代码侧，而不是放在 payload 上。**
> 它适合监控、日志、指标、资源初始化、非关键通知；**关键副作用仍然必须走持久化
> outbox 或补偿任务**，不能只靠一个可能不执行的钩子。
> 注意区分两个“lifecycle”：本章是 **per-task 钩子**；engine 的启停（`start/pause/retire/stop/close`，见 `01` §5.3）走 `TaskEngine` API、不经钩子。oneshot worker 的自毁收尾（等 quiescence → `close()` → 进程退出）属于后者 + app 入口编排，不是某个钩子触发的。

## 1. 先纠正一个说法

之前说“v2 去掉生命周期回调”，准确说法是：

- 去掉的是 **payload 对象内部、跟着数据一起走的对象内回调**；
- 保留并新增的是 **注册在 `TaskType` / `TaskEngine` 上的生命周期扩展点**。

两者区别：

| | 对象内回调 | TaskLifecycle |
|---|---|---|
| 代码位置 | payload 对象内部 | 节点注册的 handler 代码 |
| 跨节点 | 依赖对象在本地执行 | 每个 worker 节点都注册同样代码 |
| 是否被执行 | 隐式，难统一 | 运行时在固定阶段调用 |
| 失败语义 | 混在任务执行里 | 明确“观测/扩展”，默认不影响任务终态 |
| 可靠副作用 | 容易误用 | 关键动作走 outbox / 补偿任务 |

所以“Task 是数据，Handler 是代码”仍然成立；生命周期也是代码，不是数据。

## 2. 生命周期阶段

```java
public interface TaskLifecycle {
    default void onSubmitted(TaskRef ref) {}

    default void beforeExecute(TaskContext ctx) {}

    default void onSuccess(TaskContext ctx, Object result) {}

    /** 终态 outbox 收集点（成功路径）：必须送达的通知在此经 ctx.outbox() 登记。 */
    default void onOutboxSuccess(TaskContext ctx, Object result) {}

    default void onRetry(TaskContext ctx, Throwable error, int nextAttempt) {}

    default void onFailure(TaskContext ctx, Throwable error) {}

    /** 终态 outbox 收集点（失败路径）：见 onOutboxSuccess 的原子性契约。 */
    default void onOutboxFailure(TaskContext ctx, Throwable error) {}

    default void onCancelled(TaskContext ctx) {}

    default void afterExecute(TaskContext ctx, TaskOutcome outcome) {}
}
```

`TaskOutcome`：

```java
public record TaskOutcome(
        TaskId taskId,
        String typeId,
        int attempt,
        TaskState state,        // SUCCEEDED / FAILED / CANCELLED / DEAD_LETTERED / RETRY_SCHEDULED
        Throwable error,         // 无错误时为 null
        Instant startedAt,
        Instant finishedAt
) {}
```

注册方式：

```java
// 单一 TaskType
TaskType<Order, Receipt> CHARGE = TaskType.of("charge", Order.class, Receipt.class, handler)
        .withLifecycle(new ChargeMetrics());

// 整个 engine 的公共扩展（监控、日志、审计）
TaskEngine engine = TaskEngines.of(backend, config, registry, codec,
        List.of(new EngineMonitor()));
```

组合顺序：

- `beforeExecute` / `onSuccess` / `onRetry` / `onFailure` / `onCancelled`：
  **engine 级先执行，type 级后执行**；
- `afterExecute`：**type 级先执行，engine 级后执行**（类似栈的收尾）；
- 每个钩子独立隔离：一个抛异常，记录日志后继续下一个；不影响任务终态。

## 3. 执行顺序（相对 ledger 与 ack）

### 3.1 提交（producer 节点）

```
fork.submit
  -> ledger.onSubmit
       -> plan: pending++ , submitted++ , Enqueue
       -> backend.apply(plan)                  (原子)
  -> lifecycle.onSubmitted(ref)                (best-effort)
```

`onSubmitted` 在提交成功之后调用；如果它抛异常，只记录日志，不回滚提交。
它运行在 producer 节点，不保证 worker 节点可见。

### 3.2 执行（worker 节点）

```
claim
  -> ledger.onStart
       -> plan: SetTask(RUNNING, attempt, owner)
       -> backend.apply(plan)
       -> PROCEED / SKIP_*
  -> lifecycle.beforeExecute(ctx)              // 仅 PROCEED
  -> handler.handle(input, ctx)

     成功:
       -> ledger.onSucceed(...) -> apply        (终态/结果/计数/可能 settle)
       -> lifecycle.onSuccess(ctx, result)      -> Completion
     可重试:
       -> ledger.onRetry(...) -> apply          (SetTask visibleAt，pending 不变)
       -> lifecycle.onRetry(ctx, error, nextAttempt) -> Completion
     不可重试 / 重试耗尽:
       -> ledger.onFail(...) -> apply           (终态 + DLQ + 计数 + 可能 settle)
       -> lifecycle.onFailure(ctx, error)       -> Completion
     取消:
       -> ledger.onCancel(...) -> apply         (终态/计数)
       -> lifecycle.onCancelled(ctx)            -> Completion

  finally:
       -> lifecycle.afterExecute(ctx, outcome)
       -> broker.complete(completion)                // 或 SKIP 时 discard(delivery)
```

关键规则：

1. **钩子在 ledger 终态写入之后、ack 之前执行**；钩子看到的是权威结果。
2. `onSucceed/onRetry/onFail` 返回 `Completion`；`ack` 只负责消费投递句柄，
   不再承担状态写入。
3. 钩子默认**不能改变**任务终态；抛异常只记录，不重跑 handler。
4. 为什么不能靠钩子失败来重跑任务：handler 可能已经产生副作用，重跑会重复执行；
   需要重试的是“钩子里的动作”，不是整个任务。
5. `beforeExecute` 是唯一例外：它发生在 handler 之前，抛异常按任务失败处理
   （可重试/不可重试由异常类型决定）。
6. 进程崩溃时 `afterExecute` 不会执行；监控和审计必须以 ledger/事件为兜底，
   不能假设钩子一定跑完。

## 4. 钩子能做什么、不能做什么

| 用途 | 适合 | 说明 |
|---|---|---|
| 记录开始/结束时间 | 是 | ledger 本身已有时间；钩子用于自定义指标 |
| 打日志、trace span | 是 | 注意钩子在同一 worker 线程执行 |
| 资源初始化 / 释放 | 是 | `beforeExecute` + `afterExecute`；崩溃时不会释放 |
| 发送非关键通知 | 是 | 可能丢/重复 |
| 关键业务副作用（扣款、发消息、回滚） | **否** | 用 outbox 或补偿任务 |
| 修改任务结果 | 否 | 结果在 `onSucceed` 前已确定 |
| 阻塞等待同 engine 的任务 | 否 | 会占住 worker 槽，可能死锁 |

## 5. 监控示例

```java
final class EngineMonitor implements TaskLifecycle {
    private final MeterRegistry meters;

    @Override
    public void beforeExecute(TaskContext ctx) {
        meters.counter("worker.task.started", "type", ctx.typeId()).increment();
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        meters.timer("worker.task.duration",
                        "type", outcome.typeId(),
                        "outcome", outcome.state().name())
                .record(Duration.between(outcome.startedAt(), outcome.finishedAt()));
    }
}
```

- 时间线以 ledger 的 `startedAt/finishedAt` 为准；钩子只是把数据送到 metrics。
- 如果 worker 崩溃，`afterExecute` 不会执行：用 `TASK_DEAD_LETTERED`/reclaim 事件补一条
  “未知结束”的指标，而不是让监控永远缺数据。

## 6. “结束时发送消息到队列”

**一句话定义**：outbox 就是一张和终态写在同一个事务/plan 里的**待发送清单**——不直接发消息，先把"要发的消息"当成一条数据存下来，谁最后把它送出去（同引擎的通知任务、或独立 relay 扫表投 MQ）是后话；这样"业务状态已变"和"通知已准备好发送"是同一瞬间成立的。

这里有三种可靠性级别，必须选清楚：

### 6.1 钩子里直接发（best-effort）

```java
@Override
public void onSuccess(TaskContext ctx, Object result) {
    mq.publish("order.completed", toEvent(ctx, result));
}
```

- 简单；但进程崩溃、MQ 短暂不可用时可能丢；
- 也可能重复（hook 在 ack 前执行，ack 丢失会重投，但 `onStart` 见终态会跳过 handler，
  钩子也不会再执行——所以重投不会重复发；真正重复来自 MQ 自身重试）。
- 只适合“丢了也无所谓”的通知。

### 6.2 同 engine 队列：outbox（已实现）

```java
@Override
public void onSuccess(TaskContext ctx, Object result) {
    ctx.outbox().enqueue(NOTIFY, new OrderCompleted(ctx.taskId(), result));
}
```

- runtime 把 outbox 记录并入 `onSucceed` 的 `TransitionPlan`（本地锁 / Redis Lua / DB 事务）；
- 专用收集钩子在 `TaskLifecycle` 上：`onOutboxSuccess` / `onOutboxFailure` 紧跟 `onSuccess` / `onFailure` 之后、终态 apply 之前运行——那是 enqueue 的可发现入口；handler 执行中也可直接调 `ctx.outbox()`。
- 提交成功后由 relay 投递，至少一次；消费者用 `taskId` 幂等；
- 同队列/同 slot 可以直接在终态脚本里 `XADD`，不额外引入外部 MQ。
- 定向投递：源引擎在装配时**绑定**到其唯一的 outbox 目标（`engine.bindOutboxTarget(targetEngine)`，无 per-type 路由表）；relay 投到该目标，无绑定则投本引擎。（chain 续传路由是内部的，单独走。）目标引擎未注册该 type 时在 enqueue 时同步报错、发生在终态提交之前——绝不在提交后静默丢弃。
- 默认引擎恰服务一个 task type（构造时强制，见 `01`）：上面的 order 引擎与 notify 引擎是刻意分开的，槽位与优先级互不饿死。

```mermaid
sequenceDiagram
    autonumber
    participant H as "Handler / 生命周期钩子"
    participant C as "Context 收集器"
    participant W as "Worker"
    participant L as "LedgerPolicy"
    participant B as "后端 apply"
    participant R as "Outbox relay 线程"
    participant T as "目标引擎"
    H->>C: ctx.outbox().enqueue(type, payload)
    Note over C: 每次尝试私有内存, 重试或取消即丢弃
    W->>L: drainOutbox 并入 onSucceed / onFail
    L->>L: plan = 终态 SetTask + 结果 + AppendOutbox 条目
    L->>B: 原子 apply 整份 plan
    Note over B: 本地 fork 锁, Redis 同一段 Lua 内 RPUSH
    loop 每 outboxPollInterval, 默认 200ms
        R->>B: pollOutbox(16)
        B-->>R: 已持久化的条目
        R->>T: 按 typeId 查绑定引擎, fork 提交并 seal
        R->>B: markOutboxSent(entryId)
    end
    T->>T: worker claim 并执行通知任务
```

条目进入 list 之后的处理链：

1. **终态 drain**：`Worker` 先跑终态钩子，再把收集器交给 `ledger.onSucceed/onFail`，以 `AppendOutbox` mutation 并入终态 `TransitionPlan`；
2. **原子落账**：后端整批 apply 或全不 apply——本地在 fork 锁内往内存 outbox 列表追加，Redis 在与终态写入同一段 Lua 里把编码后的条目 `RPUSH` 到本队列的 outbox 列表。apply 前崩溃 = 终态和条目一起丢（投递重执行）；apply 后崩溃 = 两者都在；
3. **Relay 投递**：每个已启动引擎内部的定时线程每 `outboxPollInterval`（默认 200ms）调 `pollOutbox(16)`；逐条按本引擎 registry 查到 type 后提交为独立 fork 的通知任务（entryId 作本次投递的幂等键 + 源链路 tags），seal 之后才 `markOutboxSent`；
4. **崩溃窗口**：通知 submit 之后、`markOutboxSent` 之前崩溃 → 同一 entryId 重投（at-least-once，消费方按 entryId 去重）；
5. **丢弃规则**：重试/取消尝试中收集的条目随收集器丢弃（重执行会重新 enqueue）；type 未在本引擎注册的条目记 error 日志后丢弃，避免毒丸死循环。
6. **投递合同（2026-12-16 定案）**：relay 为 **at-least-once**，跨投递不去重——每次投递新建目标 fork，fork 内幂等键无法抑制「submit 成功但 `markOutboxSent` 失败」的重投，也无法抑制两个 relay 并发读到同一快照的双投。下游 handler 对同一 entry 可能执行多次，**必须按 `outbox.entryId` tag（或业务键）对副作用去重**；relay 级 exactly-once 不作承诺。覆盖见 `ChainOutboxDualBackendIntegrationTest`（mark 失败重投、第二跳重投、并发双 relay）。


### 6.3 外部 MQ：事务性 outbox + relay

- 终态和 outbox 行写在同一数据库事务；
- 独立 relay 轮询未发送记录，发送成功后标记；
- 这是跨系统“至少一次”的标准做法，v2.0 可作为扩展模块，不放进 core。

> 关键点：**不要用 `afterExecute` 直接做“必须送达”的动作**。它没有和终端状态绑定，
> 崩溃窗口内会丢。outbox 才是正确抽象。

## 7. 初始化与清理

```java
final class ResourceLifecycle implements TaskLifecycle {
    @Override
    public void beforeExecute(TaskContext ctx) {
        ctx.tags().put("conn", pool.borrow());
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        pool.release(ctx.tags().get("conn"));
    }
}
```

注意：

- `afterExecute` 不保证在崩溃时执行；池/文件/锁要用 TTL、租约或启动清理兜底；
- 初始化和清理必须幂等；
- 不要在钩子里做长阻塞；需要异步时投递到独立 executor，但要注意背压。

## 9. 设计约束

1. 钩子是**代码**，必须在所有可能消费该队列的节点注册；registry fingerprint 包含
   typeId 集合，**不包含** lifecycle 实现（允许不同节点有不同的监控适配器）。
2. 钩子必须线程安全、无状态或只读；同一实例可能被多个 worker 线程并发调用。
3. 钩子异常隔离；默认只记录，不影响任务。
4. 钩子内不要调用会等待同一 engine 的 API；需要派生任务时用 `ctx.forkDetached` /
   outbox，并明确是否链接。
5. 钩子执行时间计入任务耗时；监控要能区分 handler 时间和 hook 时间。
6. 钩子不参与 fencing：旧 attempt 的钩子不会因为 attempt 过期而被“撤销”，
   所以钩子里的动作必须幂等。

## 10. 实现位置与模块归属

生命周期是**代码**，和 handler 一样由节点注册，不随 payload 传输。放置位置分三类：

### 10.1 SPI 与调用点（core）

- `TaskLifecycle`、`TaskOutcome`、`LifecycleChain` 放在 `task-engine-core`，
  包名建议 `io.github.invince.taskengine.lifecycle`；
- 调用点在 core 的 worker 执行循环（`Worker` / `TaskExecutor`）：
  ```
  claim -> ledger.onStart -> apply -> lifecycle.beforeExecute -> handler
        -> ledger 终态 -> apply -> lifecycle.onXxx -> afterExecute -> ack(completion)
  ```
- `LifecycleChain` 负责组合 engine 级和 type 级钩子、隔离异常、保证顺序；
  **不放在 broker 或 ledger 里**，存储层不应该知道钩子。

### 10.2 通用实现（starter / 适配器模块）

| 实现 | 位置 |
|---|---|
| `MetricsLifecycle`（Micrometer） | `task-engine-spring-boot-starter` 或独立 `task-engine-micrometer` |
| `LoggingLifecycle` | starter |
| `TracingLifecycle`（OpenTelemetry） | 可选 `task-engine-opentelemetry` |
| `AuditLifecycle`（写审计表/日志） | 用户应用或独立模块 |

这些实现不包含业务规则，可以按节点差异化部署（例如只有部分节点接监控）。

### 10.3 业务实现（用户应用）

- `ChargeMetrics`、`OrderAudit`、`SendNotification` 这类包含业务语义的钩子，
  放在**用户应用代码**里，随 handler 一起打包；
- 必须在所有可能消费该队列的 worker 节点注册（否则行为不一致）；
- 需要可靠副作用时，钩子内使用 outbox/补偿任务，不直接依赖钩子执行成功。

### 10.4 装配示例

```java
// 应用启动时
TaskEngine engine = TaskEngines.of(backend, config, registry, codec,
        List.of(new MetricsLifecycle(meterRegistry),   // 通用
                new OrderAudit(auditRepository)));     // 业务

// 或只挂到某个 TaskType
TaskType.of("charge", Order.class, Receipt.class, handler)
        .withLifecycle(new ChargeMetrics());
```

- engine 级：该 engine 的所有任务都经过；
- type 级：只影响该 TaskType；
- 两者可叠加，顺序见 §2；
- 没有 JVM 全局静态注册，每个 engine 独立。

## 11. 待决问题

已汇总到 ：

- 钩子失败策略：**已定，不设 `FAIL_TASK`/`DEAD_LETTER` 档**——终态钩子失败只记账忽略（任务终态已落盘不可改判），`beforeExecute` 异常按任务失败语义。
- 钩子是否支持异步执行；异步时如何保证顺序与背压？
- `ctx.outbox()` 是否进入 v2.0；外部 MQ 的 relay 是否作为独立模块？
- `onSubmitted` 是否保留（producer 侧、best-effort）？
- 钩子顺序（engine/type、before/after）是否需要更细的 `Order` 注解？
