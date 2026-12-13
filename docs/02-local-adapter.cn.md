# 02 - 本地实现（task-engine-local）

目标：在单 JVM 内实现与分布式**相同的 fork/join 语义**，作为默认后端、单元测试后端
和分布式行为的测试床。它追求低开销，但不在语义上“偷懒”。

## 1. 组成

`task-engine-local` 只提供一个 backend 实现：`LocalTaskBackendOps`。

```
LocalTaskBackendOps                 ← 唯一 backend SPI 实现
  ├── ready / in-flight / delayed / DLQ
  ├── fork state + version + results
  ├── signal listeners
  └── fault injection

StandardEngineBackend.of(ops)   ← core 提供
  ├── StandardTaskBroker
  ├── StandardForkLedger
  ├── StandardDelayScheduler
  └── StandardSignalBus
```

本地 engine 的 worker 级后端用 core 内置的 `LocalWorkerBackendOps`（开虚拟线程，见 `01` §4.7）——本地档不需要单独的 worker 模块。

不存在 `LocalTaskBroker` / `LocalForkLedger`。四个语义接口由 core 的标准适配器实现，
local 只负责内存版的 `claim/ack/snapshot/apply/schedule/watch`。

## 2. LocalTaskBackendOps 数据结构

```java
final class LocalTaskBackendOps implements TaskBackendOps {
    final BlockingDeque<Envelope> ready = new LinkedBlockingDeque<>(capacity);
    final DelayQueue<DelayedEnvelope> delayed = new DelayQueue<>();
    final ConcurrentHashMap<TaskId, InFlight> inFlight = new ConcurrentHashMap<>();
    final ConcurrentHashMap<ForkId, ForkRecord> forks = new ConcurrentHashMap<>();
    final ConcurrentLinkedQueue<DeadLetter> deadLetters = new ConcurrentLinkedQueue<>();
    final ScheduledExecutorService reaper;
}
```

`InFlight`：

```java
record InFlight(TaskId taskId, Envelope envelope, int deliveryCount,
                long leaseDeadlineNanos, String consumer) {}
```

`ForkRecord`：

```java
final class ForkRecord {
    final ForkId id;
    final ReentrantLock lock = new ReentrantLock();
    long version;
    ForkState state = OPEN;
    long submitted, pending, succeeded, failed, cancelled, links;
    long nextSequence;
    final Map<TaskId, TaskRecord> tasks = new HashMap<>();
    final List<EncodedResult> results = new ArrayList<>();
    final Set<ForkId> children = new HashSet<>();
    ForkId parent;
    Instant createdAt, settledAt, expiresAt;
    final List<Runnable> settledListeners = new ArrayList<>();
}
```

## 3. TaskBackendOps 实现

### 3.1 claim / renew / ack / nack

- `priority` 分级：ready 按 LOW/NORMAL/HIGH 分道存放，`claim` 依次取高优先分道非空者，再执行下条的临界区要求。`claim`：`ready.pollFirst(timeout)` 与“登记 in-flight + 租约截止时间”必须在同一临界区
  完成，避免 reaper 与 claim 之间出现不可见状态。
- `renew`：刷新租约。
- `ack`：移除 in-flight。
- `nack(RETRY, delay)`：移除 in-flight，放入延迟队列；`DEAD_LETTER`：移除并写死信。
- **reaper**（每 `visibilityTimeout / 4`）：租约过期的 in-flight 重新入队，
  `deliveryCount + 1`；超过最大投递数则死信。
- 本地正常路径不会重复投递；重复只会在显式故障注入、`stop(ABORT)` 或测试模拟崩溃时出现，
  用以验证与分布式一致的 at-least-once 行为。

### 3.2 snapshot / apply / results

```java
ForkSnapshot snapshot(ForkId fork, SnapshotProjection p) {
    ForkRecord r = forks.get(fork);
    r.lock.lock();
    try {
        // 按投影过滤 tasks 拷贝：null=全部，空=不读，非空=只拷贝命中的记录
        return new ForkSnapshot(r.version, r.state, counts, filteredTasksCopy(r, p), ...);
    } finally {
        r.lock.unlock();
    }
}

ApplyResult apply(TransitionPlan plan) throws ConflictException {
    ForkRecord r = forks.get(plan.fork());
    r.lock.lock();
    try {
        if (plan.guard() == VersionGuard.REQUIRED && r.version != plan.expectedVersion())
            throw new ConflictException();   // SKIP：锁已串行，免 version 比较，仍递增
        for (Mutation m : plan.mutations()) applyMutation(r, m);
        r.version++;
        return new ApplyResult(r.version, plan.sequence());
    } finally {
        r.lock.unlock();
        notifySettledOutsideLock(r);
    }
}
```

- `apply` 是唯一的写入口；`StandardForkLedger` 负责计算 plan，local 只做原子应用。
- `CreateFork` 在锁内创建空 `ForkRecord`；未知 fork 的 `snapshot` 返回 `version=0`。
- `Enqueue` 在锁内写入本地 ready 队列；`pending++` 与入队不可分。
- `SetTask` 更新任务状态/attempt/visibleAt；`AppendResult` 追加结果；
  `UpdateFork` 更新计数和状态；`WriteDeadLetter` 写死信；`LinkChild`/`CancelSubtree`
  更新 fork 关系。
- settle 通知在锁外执行，避免 listener 反向获取锁导致死锁。
- `results` 返回指定 sequence 之后的结果；retention 到期后返回 `EXPIRED`。

### 3.3 schedule / watch / publish

- `schedule`：放入 `DelayQueue`，到期后重新进入 ready；关闭时取消并计数。
- `watch`：同步回调；异常隔离，单个 listener 失败不影响其他 listener。
- `publish`：触发本地 listener；仅用于唤醒/取消广播，状态以 ledger 为准。

## 4. 线程模型

- **worker**：由 WorkerSupervisor 按 `spawnMode`/`maxSlots` 管理虚拟线程槽，
  每个槽同步地 claim → execute → ack。槽的种类随创建请求而定：
  `PERMANENT` 常驻到 `stop()`；`ONESHOT` 处理一条投递（或空闲超时）后退出槽位。
  本地需求信号由 `submit` 直接触发（无需轮询）。没有双层线程结构。
- **reaper**：单个守护线程。
- **scheduler**：单个守护线程。
- **TTL cleaner**：单个守护线程。
- 任务执行线程就是 worker 线程，取消时直接 `interrupt`。
- handler 阻塞在虚拟线程上是廉价的；并发上限由 `maxSlots` 控制（`-1` 为 unlimited）。

## 5. 执行流程

### 5.1 submit

```
fork.submit(type, input)
  -> StandardForkLedger.onSubmit
       snapshot -> LedgerPolicy.planSubmit
       plan = [CreateFork(首次), UpdateFork(pending+1, submitted+1), Enqueue(envelope)]
       ops.apply(plan)          // 本地锁内一次完成
  -> lifecycle.onSubmitted(ref)
```

### 5.2 worker

```
claim -> StandardForkLedger.onStart
  PROCEED  -> handler.handle -> onSucceed -> lifecycle -> complete(Completion)
  SKIP_*   -> ack(delivery)
```

### 5.3 重试

```
handler 抛可重试异常
  -> StandardForkLedger.onRetry
       plan = [SetTask(READY, attempt+1, visibleAt), ...]
       ops.apply(plan)
  -> lifecycle.onRetry
  -> ack(original delivery)
```

### 5.4 取消

```
fork.cancel()
  -> StandardForkLedger.cancel
       plan = [UpdateFork(CANCELLED), CancelSubtree]
       ops.apply(plan)
  -> StandardSignalBus.publish(cancel)
  -> worker 检查 token / 中断 in-flight 线程
  -> 未开始的消息 claim 时由 onStart 返回 SKIP_CANCELLED -> ack
```

## 6. 语义与限制

**与分布式一致**

- fork/task 状态机、join 幂等、结果排序、attempt fencing、重试/死信、取消语义、
  pause/drain/stop 行为、启动 fingerprint 校验。

**本地特有**

- 无跨进程持久化：JVM 退出后所有队列、fork、结果丢失。
- 无网络分区、无 Redis 故障；这些由分布式适配器覆盖。
- 可以直接传递对象引用，无需序列化。
- 队列可阻塞生产者（有界时）。

**限制**

- 单 JVM 的并发上限受堆和线程数限制；不适合跨节点扩容。
- 结果保存在内存，必须设置 retention / maxTasks / maxResultBytes，防止泄漏。
- 故障注入只在测试配置中启用（`LocalFaults.dropAck()`、`crashAfterExecute()` 等），
  生产默认关闭。

## 7. 配置

> **实现状态**：`LocalBackendConfig`（有界容量/入队策略）尚未接线为配置对象；ready lane 目前无界。§8 的有界队列死锁分析待其落地后生效。


```java
public record LocalBackendConfig(
        int queueCapacity,            // <= 0 表示无界
        EnqueuePolicy enqueuePolicy,  // BLOCK | FAIL | DROP
        Duration reaperInterval,
        boolean faultInjectionEnabled
) {}
```

## 8. 为什么值得单独实现

- 让 `core` 的开发不依赖 Redis；
- 让业务方在单进程内获得完整的 fork/join/重试/取消/结构化子任务能力；
- 让分布式适配器的每个语义点都有可重复、毫秒级的对照测试；
- 作为“参考 TaskBackendOps 实现”，任何新后端（Kafka、SQS、JDBC）都可以先对齐本地语义。

## 9. 待实现时验证的点

- 有界队列 + 阻塞生产者不会与 join 互锁（join 不占 worker 槽）。
- `pause` 时 in-flight 继续完成，不再 claim。
- `drain` 能看到延迟重试与 open fork，不会假空闲。
- `stop(ABORT)` 后 in-flight 消息可被重新投递（模拟下一次启动）。
- fork TTL 清理不会删除仍可 join 的已完成结果（retention 语义）。
- `apply` 的版本冲突路径：并发 submit/complete 时只有一个成功，另一个重算 plan。
