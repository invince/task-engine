# 09 - 失败、回滚与补偿

> 旧写法在 payload 对象上挂 `onError` / `onRollbackBeforeRetry` 等对象内回调。
> v2 去掉了 **payload 对象上的**回调，但保留并统一了注册在代码侧的 `TaskLifecycle`
> （见 `10-lifecycle.md`）。原因不是回滚不重要，而是**回调不能作为分布式正确性的保证**：
> 任务可能在任何节点、任何 attempt 上执行，进程可能直接崩溃。正确性必须建立在
> 持久状态和幂等操作上，而不是“失败时一定会调到我”。

## 1. 生命周期钩子与回滚的分工

生命周期钩子（`onFailure`、`afterExecute` 等）适合监控、日志、资源清理和
**非关键**通知。它不保证在崩溃时执行，也不应该承担关键业务回滚。

| 用途 | 放在哪里 |
|---|---|
| 监控开始/结束、日志、trace | `TaskLifecycle`（`10`） |
| 局部资源清理 | handler `finally` + `TaskLifecycle.afterExecute` |
| 重试前清理 | cleanup-on-start / attempt 作用域（本文 §4） |
| 关键失败补偿 | 补偿任务（本文 §5），由 DLQ/终态驱动 |
| 关键“完成通知” | outbox / 补偿任务，不要只靠钩子 |

对象内回调到统一钩子的映射：

| 对象内回调 | TaskLifecycle |
|---|---|
| `onEnqueue` | `TaskLifecycle.onSubmitted`（producer 侧，best-effort） |
| `onStart` | `TaskLifecycle.beforeExecute` |
| `onFinish` | `TaskLifecycle.onSuccess` / `afterExecute` |
| `onError` | `TaskLifecycle.onFailure` + **补偿任务**（关键回滚） |
| `onRollbackBeforeRetry` | `TaskLifecycle.onRetry` + **cleanup-on-start** |
| `onCancelToDo/onCancelProcessing/onTaskCancelled` | `TaskLifecycle.onCancelled` + `finally` + 可选补偿任务 |

事件（`EngineEvent`）只用于观测，不作为回滚正确性的唯一依据：内存 listener 丢事件、
进程退出都会漏。关键补偿必须落到**持久任务**上。

## 2. 先区分四种“回滚”

| 类型 | 例子 | 正确做法 |
|---|---|---|
| attempt 局部清理 | 临时文件、半写 buffer、本地锁 | handler `try/finally`，或 cleanup-on-start |
| 单任务最终失败补偿 | 扣款失败要释放额度 | 持久化**补偿任务**，幂等、可重试 |
| 跨步骤/跨服务 saga | 订单取消要退库存 + 退款 | 显式补偿任务链/编排，记录业务状态 |
| 数据库事务 | 同一数据源内的多表写 | 本地事务；runtime 不负责 |

runtime 能保证的是“任务最终被记录为成功/失败/死信”，**不保证回滚业务副作用**。

## 3. attempt 局部清理

适合资源都在当前进程内、能在异常路径释放的场景：

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            Path tmp = tempDir.resolve(
                    ctx.taskId() + "-" + ctx.attempt());
            try {
                writeRequest(tmp, order);
                return gateway.charge(read(tmp));
            } catch (Exception e) {
                Files.deleteIfExists(tmp);
                throw e;
            }
        });
```

注意：

- `finally` 在 `kill -9`、OOM、机器断电时不会执行；
- 因此临时资源用 **attempt 作用域命名 + TTL 清理**，不要依赖“失败时一定删”；
- 清理操作本身要幂等（`deleteIfExists`、`DELETE ... IF EXISTS`）。

## 4. 重试前清理：cleanup-on-start

旧写法的重试前回调假设“失败后马上在同一对象上清理”，而重试可能发生在
另一个节点，所以把清理放到**下一次 attempt 的开始**：

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            // 幂等：清掉该任务之前 attempt 留下的半成品
            staging.cleanup(order.id(), ctx.taskId());

            Staged staged = staging.write(order.id(), order);
            return gateway.charge(staged);
        });
```

规则：

- 清理必须幂等，且能处理“上一次根本没留下东西”的情况；
- 不要依赖 `ctx.attempt()` 的连续性（reclaim / 重投可能跳过或重复）；
- 更好的方式是把每次 attempt 写成独立 key/文件，成功时原子切换，旧 attempt 由 TTL 回收。

## 5. 最终失败补偿

### 5.1 当前 v2.0 可用的方式：补偿即任务

把“回滚”写成一个普通 `TaskType`，由最终失败触发：

```java
record ChargeFailure(String orderId, String taskId, int attempts,
                     String errorCode, String errorMessage) {}

TaskType<ChargeFailure, Void> COMPENSATE_CHARGE = TaskType.of(
        "charge.compensate", ChargeFailure.class, Void.class,
        (f, ctx) -> {
            // 幂等：先查业务状态，已回滚则直接返回
            if (ledger.isReleased(f.orderId())) {
                return null;
            }
            credit.release(f.orderId());
            return null;
        });
```

触发源按可靠性从低到高：

| 触发方式 | 可靠性 | 适用 |
|---|---|---|
| handler 内 `catch` 后 submit | 进程崩溃会丢 | 非关键、尽力而为 |
| `EngineEvent` 监听 | 内存事件可能丢/重复 | 观测、告警、非关键 |
| DLQ / 终态扫描 | 持久、至少一次 | **关键补偿**（推荐） |
| 与 `onFail` 同原子的 outbox | 不丢、至少一次 | 后续增强（见 §5.2） |

handler 内触发的写法（仅建议用于可丢失场景，且只覆盖 fatal，不覆盖重试耗尽）：

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            try {
                return gateway.charge(order);
            } catch (FatalTaskException e) {
                Fork<Void> comp = ctx.forkDetached(
                        ForkOptions.defaults("charge.compensate"));
                comp.submit(COMPENSATE_CHARGE, failureOf(order, ctx, e));
                comp.seal();
                throw e;
            }
        });
```

重试耗尽的场景 handler 自己不知道（也不应该知道），必须由 DLQ/终态驱动。

更好的生产做法是消费 DLQ 或 `TASK_DEAD_LETTERED` 事件，派发补偿任务；补偿任务自己
带 `RetryPolicy`、失败进 DLQ、需要人工兜底。

### 5.2 建议增强：`withCompensation`

把补偿声明在 `TaskType` 上，由运行时在最终失败时**原子地**入队补偿任务：

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class, handler)
    .withRetry(RetryPolicy.exponential(3, Duration.ofSeconds(1), 2.0, Duration.ofMinutes(1)))
    .withCompensation(COMPENSATE_CHARGE);   // TaskType<FailureRecord, Void>
```

语义：

1. `onFail` 在同一原子单元内：写 FAILED、pending--、把补偿 envelope 入队；
2. 补偿任务和原任务同队列（或配置的 compensation 队列），因此 Redis 下可同 slot 原子；
3. 补偿任务是普通任务：有自己的重试、死信、观测；
4. 补偿任务幂等键建议用 `原 taskId`；
5. 补偿任务本身失败 → DLQ，需要人工/告警，不会无限递归。

这条增强解决 §5.1 的“触发源可能丢”问题，但需要新增 API 和 ledger 字段，
因此列为待决项（见 `08` §5 和本文 §10）。

### 5.3 补偿的幂等

补偿任务和普通任务一样是 at-least-once：

- 用**原 taskId + 业务键**做唯一约束/幂等键；
- 先查业务状态再执行（`already released?`）；
- 不要在补偿里依赖“这是第几次补偿”；
- 补偿成功也要记录业务状态，供重复调用判断。

## 6. 取消的回滚

取消是协作式、best-effort：

```java
TaskType<Order, Receipt> CHARGE = TaskType.of(
        "charge", Order.class, Receipt.class,
        (order, ctx) -> {
            try {
                return gateway.charge(order, ctx.cancellation());
            } catch (TaskCancelledException e) {
                gateway.voidIfCharged(order);   // 幂等检查
                throw e;
            } finally {
                staging.cleanup(ctx.taskId());
            }
        });
```

注意：

- `fork.cancel()` 是终态，但不等待 in-flight 副作用结束；
- 取消前已成功的结果保留；取消后迟到的成功结果被忽略（见 `01` §3.8）；
- 如果取消也需要业务补偿，和最终失败一样，派发补偿任务，不要假设 in-flight 已停。

## 7. Fork / 批次级失败

- `JoinResult.failures()` 看哪些子任务失败；`requireAllSucceeded()` 决定是否抛；
- 父任务 catch 后可以决定整批补偿（例如整单回滚），补偿任务用**确定性 taskId**
  保证父任务重跑不会重复派发；
- `LinkOptions.failParentOnChildFailure` 可让子失败直接导致父失败；
- 父任务自己也是 at-least-once，重跑时先查业务状态，避免重复补偿。

## 8. 不要做的事

- 不要在 `EngineEvent` listener 里执行不可回滚的关键业务动作（事件可能丢/重复）；
- 不要用 `finally` 承担跨进程的资源回收；
- 不要把“回滚”实现成删除消息或修改队列（消息不是业务状态）；
- 不要假设 attempt 从 1 连续递增；
- 不要在补偿任务里再抛可重试异常而不设上限。

## 10. 待决

> 统一跟踪见 。

1. ~~是否加入 `TaskType.withCompensation(...)`~~ **已定：下一版再加**（本版靠 §3/§4 的局部清理与 cleanup-on-start 顶住）；
2. DLQ 的程序化消费 API（`engine.deadLetters()` / `DeadLetterSource`）；
3. 补偿任务放同队列还是独立 compensation engine（独立 engine 可单独限流/隔离）；
4. 补偿失败后的运维流程（DLQ 重放、人工确认、告警级别）；
5. 跨服务 saga 是否需要 v2.0 提供编排层（当前建议业务侧实现或后续模块）。
