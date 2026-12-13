# 08 - 原子性边界、不变量与注意事项

> 本文把所有“必须一起成立”的操作集中列出，作为 core 与适配器的实现契约。
> 设计原则：**状态以 ledger 为准，消息流以 broker 为准；每个跨两者的写操作要么在一个
> 原子单元内完成，要么用一个明确的补偿/重放路径兜底。**

## 1. 需要原子性的操作

“原子”指的是：中间状态不可见，崩溃后不会留下“一半”的结果。

| # | 操作 | 必须一起成立 | 本地实现（`LocalTaskBackendOps`） | Redis 实现（`RedisTaskBackendOps`） |
|---|---|---|---|---|
| A1 | `fork.submit` | 检查 OPEN、maxTasks；`submitted++`、`pending++`、分配 sequence；消息入队 | 同一把 fork 锁 + 入队 | 单条 Lua（fork hash + XADD） |
| A2 | `seal` 与并发 submit | 二者最多一个成功；seal 后 pending==0 立即 DONE | `apply` 锁内判定 | 单条 Lua |
| A3 | `onStart` | 检查终态/取消/attempt；置 `RUNNING(attempt, owner)` | `apply` 锁内 | 单条 Lua |
| A4 | `onSucceed` | 任务终态、结果追加、`succeeded++`、`pending--`、可能置 DONE、发事件 | `apply` 锁内 | 单条 Lua |
| A5 | `onRetry` | 校验 attempt；记录 error、`attempt+1`；**pending 不变** | `apply` 锁内 | 单条 Lua |
| A6 | `onFail` | 校验 attempt；置 FAILED、`pending--`、可能置 DONE | `apply` 锁内 | 单条 Lua |
| A7 | 单任务取消 | `cancelRequested` 标记；未开始的任务 `pending--` 并终态 | `apply` 锁内 | 单条 Lua |
| A8 | `fork.cancel` | fork 置 CANCELLED、递归标记 children、发广播 | `apply` 锁内递归 | 单条 Lua，所有 key 同 slot |
| A9 | `link` | 父 `pending++`、`links++`、children 集合、子 `parent` 字段 | 父+子锁（固定顺序） | 单条 Lua |
| A10 | 子 fork settle | 子终态 + 父 `pending--` + 可能父 DONE + 逐级传播 | `apply` 锁内递归 | 单条 Lua，限制深度 |
| A11 | 延迟重试写入 | 延迟副本（dueAt + payload）持久化后，才 ack 原消息 | `apply` 写入延迟队列 | 单条 Lua（ZADD + HSET） |
| A12 | 延迟重试提升 | 从 ZSET/HASH 取出 → 回到 stream，只提升一次 | `DelayQueue` 单消费者 | 单条 Lua |
| A13 | 死信 | `onFail` + 写 DLQ + ack | `apply` 同锁内写 DLQ | 单条 Lua（终态 + DLQ） |
| A14 | reclaim | 所有权转移 + `onStart` 重新判定；超 maxDeliveries 走死信 | reaper | `XAUTOCLAIM` + `apply` |
| A15 | join | **先订阅再读快照**；之后事件或轮询 | `settled` future | SUBSCRIBE + snapshot + poll |
| A16 | 结果保留清理 | 清理与 join 读取不能交错到“读到一半过期” | TTL cleaner 锁 | TTL/脚本，join 读快照 |
| A17 | 生命周期钩子 | 在 ledger 终态写入之后、ack 之前执行；异常隔离，不改终态 | 锁外调用 | 脚本外调用 |
| A18 | `apply(plan)` 并发 | 同一 fork 的 plan 串行化；结构类版本不匹配必须整体失败，完成类免版本比对靠 attempt+原子增量 | fork 锁 + version（结构类） | Lua 按 guard 校验 HASH version |

补充：

- A1 是**提交不变量**：消息在 broker 可见之前或同时，fork pending 已经增加。
  不允许“消息先可见、pending 后增加”，否则 join 可能提前 settle。实现方式是
  `StandardForkLedger.onSubmit` 生成含 `Enqueue` 的 `TransitionPlan`，由
  `TaskBackendOps.apply` 一次原子写入。
- A4 是**完成不变量**：结果与计数在同一原子单元里，否则会出现“有结果但 pending 未减”
  或反之。实现方式是 `StandardForkLedger.onSucceed` 生成 plan，`apply` 一次写入。
- A6/A13 失败路径同样必须先写终态、DLQ，再 ack；`apply` 把 `WriteDeadLetter`
  与 `UpdateFork` 放在同一 plan，消除“终态已写、DLQ 缺失”的窗口。
- A17 的钩子不改变终态；关键“完成通知”必须用 outbox 与终态同原子写入，不能只靠钩子。
- A9/A10 的锁顺序必须固定（先父后子，或按 ForkId 排序），避免死锁。
- **A18 是总边界**：`apply(plan)` 是唯一的跨对象写入口；`snapshot` 只读，
  不产生副作用。版本冲突不是错误，由 core 重读并重算。

## 2. 全局不变量

实现和 TCK 都按这些断言验证：

| # | 不变量 |
|---|---|
| I1 | 每个义务（任务或 link）在父 fork 的 `pending` 中恰好计数一次 |
| I2 | **ack 之前，任务终态或下一份持久副本必须已经存在** |
| I3 | 每个 task/attempt 最多记录一次终态（attempt fencing） |
| I4 | 每个成功任务最多追加一条结果，`sequence` 单调且可排序 |
| I5 | fork 只在 `SEALED` 且 `pending==0` 时 settle；取消是唯一例外（立即终态） |
| I6 | 不存在“消息已可见但 pending 未增加”的窗口 |
| I7 | join 幂等；retention 内成功结果不可变；多个等待者结果一致 |
| I8 | 参与同一 Lua 的所有 key 在同一 slot（Redis Cluster hash tag） |
| I9 | `onStart` 的 `PROCEED` 是执行 handler 的唯一入口；其余返回一律直接 ack |
| I10 | 结果解码只使用 registry 中声明的类型，不做任意多态反序列化 |

## 3. 非原子窗口与兜底

这些窗口是设计上接受的，但必须知道后果：

| 窗口 | 后果 | 兜底 |
|---|---|---|
| submit 的 `apply` 已提交，客户端没收到回复 | 调用方重试可能**重复提交** | 调用方使用确定性 TaskId/幂等键；或接受重复（至少一次） |
| `onSucceed` 的 plan 已 apply，ack 丢失 | 消息重投 | `onStart` 见终态 → 直接 ack |
| 延迟副本已写，ack 前崩溃 | 延迟消息多执行一次 | attempt fencing，结果只记一次 |
| `apply(plan)` 版本冲突 | 本次 plan 整体失败，无部分写入 | `StandardForkLedger` 重新 snapshot、重算、有限次重试 |
| 取消与成功并发 | 二者都可能发生 | 终态 first-writer-wins；迟到的成功被忽略 |
| worker 长时间 GC | 租约被他人 reclaim | fencing 丢弃旧结果 |
| pub/sub 丢事件 | join 可能晚醒 | `joinPollInterval` 轮询兜底 |
| retention 到期 | join 返回 `EXPIRED` | 提前设置足够 retention，或缩小 fork 粒度 |
| 跨队列/跨 engine 操作 | 无原子性 | 用编排任务或 chain ledger，不在 core 内假装跨队列事务 |
| 本地 JVM 崩溃 | 队列、fork、结果全丢 | 本地适配器定位为单进程/测试；生产用分布式 |
| Redis AOF `everysec` 故障 | 可能丢最近约 1 秒写入 | 需要提交确认持久时用 `appendfsync always`，并接受性能代价 |
| 节点时钟偏差 | 延迟时间略有偏差 | 关键顺序不依赖时钟；dueAt 只影响“多晚”，不影响“是否只执行一次” |
| handler 副作用 | 至少一次会重复执行 | handler 必须幂等；用 `ctx.taskId()+ctx.attempt()` 做幂等键 |

## 4. 各适配器的实现要求

### 4.1 本地（`LocalTaskBackendOps` + `Standard*`）

- `StandardForkLedger` 的每个状态转换都生成 `TransitionPlan`；`LocalTaskBackendOps.apply`
  在对应 `ForkRecord.lock` 内完成全部 mutation 并递增 version。锁内只做内存操作，
  **不要在锁内执行 handler 或阻塞回调**。
- `settled` future 在锁外 complete，避免回调反向获取锁导致死锁。
- `LocalTaskBackendOps.claim` 必须把“从 ready 取出”和“登记 in-flight/租约”放在同一临界区；
  否则 reaper 与 claim 之间会出现不可见状态。
- `fork.cancel` 递归子 fork 时按固定顺序加锁（或先收集 ID 再逐个加锁）。
- 本地没有持久化：进程崩溃即丢数据，这是定位差异，不是 bug。
- 只有一套 `StandardTaskBroker`/`StandardForkLedger`/`StandardDelayScheduler`/
  `StandardSignalBus`；不存在本地专属的四个实现。

### 4.2 Redis（`RedisTaskBackendOps` + `Standard*`）

- 所有多 key 脚本必须同 slot；队列 key、fork key、results、delayed 使用同一 hash tag。
- `apply(plan)` 是一条 Lua：`guard=REQUIRED` 时先校验 `fork.version`（SKIP 跳过，见 `docs/13` §5），再执行全部 mutation 并递增 version；
  冲突返回 `CONFLICT`，由 `StandardForkLedger` 重算。
- 脚本只做状态判断与写入，不做网络/大对象操作；结果 bytes 先编码再进脚本。
- `XAUTOCLAIM` 与 `onStart` 之间不是原子的：claimed 消息仍要经过 `onStart` fencing。
- `XACK` 放在 `apply`（终态/延迟副本）之后；`XDEL` 可选，不能替代 PEL 清理。
- `XTRIM`/`MAXLEN` 不能在仍有 pending 时盲目执行。
- 主从切换 + `everysec` 有丢写窗口；对“提交必须持久”的场景需要显式配置。
- 只有 `RedisTaskBackendOps`；不要为 Redis 复制一份 broker/ledger 状态机。

### 4.3 JDBC（`JdbcTaskBackendOps` + `Standard*`）

- `apply(plan)` 在一个数据库事务内完成：`UPDATE iw_fork ... WHERE version=?`，
  affected rows = 0 → `ConflictException`；全部 mutation 成功后 `version++`。
- `claim` 使用 `FOR UPDATE SKIP LOCKED`，租约时间使用数据库 `now()`。
- 完成/重试/失败/死信/link 全部并入 `apply`，不要拆成两个事务。
- handler 执行期间不持有事务；claim 与 apply 都是短事务。
- `SignalBus` 默认 no-op + 轮询，不能依赖数据库通知保证正确性。

## 5. 设计上仍需确认的缺口

这些问题当前文档没有给出最终答案，进入实现前要拍板：

> 统一跟踪见 。

1. **submit 幂等键**：`Fork.submit` 目前没有 idempotency key。客户端超时重试会重复提交。
   建议在 `TaskOptions` 增加 `idempotencyKey`（或允许调用方指定确定性 `TaskId`），
   backend 按 key 去重；本地同样按 key 去重。
2. **取消后的迟到成功**：规则应明确为“终态 first-writer-wins，迟到成功不写结果、
   不增加计数、直接 ack”；`JoinResult` 只包含取消前已成功的结果。
3. **结果超限的失败路径**：`maxResultBytes` 超限应在 `onSucceed` 之前判定，
   转成 fatal/DLQ，而不是“任务成功但结果无法保存”。
4. **attach 到终态 fork**：`engine.attach(forkId)` 对 `DONE/CANCELLED/EXPIRED` 的行为
   需要定义（建议只读快照或抛 `ForkClosedException`）。
5. **AOF 配置**：`everysec` 的丢写窗口已写入 `03`/`11` 的运维说明；实现时仍需决定
   是否提供 `appendfsync always` 的配置档与性能告警。
6. **`PER_TASK` 结果引用**：tasks hash 只存结果引用还是内联结果，需要与
   `maxResultBytes`、retention 一起定。

已解决：

- **DLQ 原子性**：`WriteDeadLetter` 已并入 `onFail` 的 `TransitionPlan`，
  与终态/计数在同一个 `apply` 中完成（A13）。
- **本地 claim 临界区**：已写入 `02` §3.1 与本文 A18。
- **跨 SPI 提交/完成原子性**：统一由 `TaskBackendOps.snapshot/apply` 承担。

## 6. 验证清单（TCK 必测）

- [ ] submit 与 seal 并发：最多一个 submit 成功；seal 后空 fork 立即 DONE
- [ ] 提交后立刻 join：不会因“pending 未加、消息已见”而提前返回
- [ ] onSucceed 后 ack 前崩溃：重投不重复记账
- [ ] 延迟副本写入后崩溃：最多多执行一次，不丢任务
- [ ] onFail 与 DLQ 的失败注入（见 §1 A13）
- [ ] 取消与成功竞态：终态只记一次
- [ ] link 与父 settle 并发：父不会在 link 完成前 DONE
- [ ] reclaim 与旧 worker 迟到结果：fencing 丢弃
- [ ] join 与 retention 过期：返回 EXPIRED，不抛未定义异常
- [ ] 同 fork 多等待者：结果一致、只唤醒不丢事件
- [ ] 跨队列限制：不做跨队列原子承诺
