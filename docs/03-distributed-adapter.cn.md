# 03 - 分布式实现（task-engine-redis）

目标：用 Redis 实现与本地一致的 fork/join 语义，支持多 producer、多 worker、节点崩溃、
滚动升级。选型：**Redis Streams + Consumer Group + Lua**（Redis 6.2+，需要 `XAUTOCLAIM`）。

`task-engine-redis` 只实现一个 `TaskBackendOps`：`RedisTaskBackendOps`。
它不实现 `RedisTaskBroker` / `RedisForkLedger`；四个语义接口由 core 的
`Standard*` 适配器提供，Redis 只负责 `claim/ack/snapshot/apply/schedule/watch`。

客户端选型不绑 Redisson 的集合对象（可用其连接发原生命令亦可换 Jedis/Lettuce），理由之一是延迟队列不用 Redisson 的 `RDelayedQueue`/`RScheduledExecutorService`：①它以 Redisson codec 序列化整个对象、而我们传的是 envelope 字节（类型契约分离）；②其到期搬运是客户端实例内的调度线程、对我们的 `apply` 脚本不可见也无法同原子（状态与延迟副本必须同脚本落盘，§6.4）；③目标队列是 `RBlockingQueue` 而不是 Stream+PEL，与 reclaim 模型不兼容。自研定时器统一路径同理不应混用。延迟区自研 ZSET+HASH 是同一取舍在 v2 的版本。

不选阻塞队列（`RBlockingQueue`）作为核心，因为 Streams 原生提供：

- consumer group（一条消息只投递给一个 worker）；
- Pending Entries List（PEL，未 ack 的消息可追踪）；
- `XAUTOCLAIM`（租约到期后回收）；
- `XPENDING` / `XINFO`（监控与积压分析）。

## 1. 拓扑

```
                 ┌────────────── Redis ──────────────┐
producer ───────►│ stream q:{orders}:stream          │
(engine)         │ delayed zset + payload hash       │
                 │ fork ledger (hash + results)      │
                 │ pub/sub channels                  │
                 └───────▲───────────────▲───────────┘
                         │               │
                   consumer group  ──────┘
                   ┌─────┴─────┐   ┌───────────┐
                   │ worker A  │   │ worker B  │
                   │ engine    │   │ engine    │
                   └───────────┘   └───────────┘
```

节点角色可以混合：同一进程既 submit 又消费（`FULL`），也可以只做 producer 或 worker。
join 通常发生在 producer 节点，但不影响 worker。

## 2. Key 布局

所有 key 使用 `iw2:` 前缀（可配置），并用 **hash tag `{queue}`** 保证同一队列的 key
在 Redis Cluster 中落在同一 slot（Lua 脚本要求）。

| Key | 类型 | 说明 | TTL |
|---|---|---|---|
| `iw2:{orders}:stream` | Stream | 待执行 envelope | 不主动过期；监控积压 |
| `iw2:{orders}:group` | consumer group | 所有 worker 共享 | - |
| `iw2:{orders}:delayed` | ZSET | member=`delayId`，score=dueAt(ms) | - |
| `iw2:{orders}:delayed:data` | HASH | delayId -> envelope bytes | 随 ZSET |
| `iw2:{orders}:dlq` | Stream | 死信（envelope + error 元数据） | 可配置 |
| `iw2:{orders}:meta` | HASH | registry fingerprint、schema 版本、配置指纹 | - |
| `iw2:{orders}:fork:{forkId}` | HASH | fork 状态、计数、`version` | retention |
| `iw2:{orders}:fork:{forkId}:tasks` | HASH | taskId -> task 状态/attempt/error（不含 payload） | retention |
| `iw2:{orders}:fork:{forkId}:results` | LIST | 编码后的成功结果（按 sequence 追加） | retention |
| `iw2:{orders}:fork:{forkId}:children` | SET | 链接子 fork | retention |
| `iw2:{orders}:fork:{forkId}:events` | PUB/SUB | join 唤醒 / 取消广播 | - |

说明：

- `{orders}` 是 hash tag；所有 fork key 与队列 key 同 slot，Lua 可以原子操作。
- 一个队列一个 slot 意味着该队列的负载集中在一个 Redis slot。规模更大时按队列名分片，
  而不是把同一队列拆到多 slot（会失去原子性）。
- fork key 在 settle 后设置 `EXPIRE`；未 settle 的 fork 也应有上限/告警，防止泄漏。
- fork hash 中的 `version` 是结构类转换的乐观锁（`guard=REQUIRED` 时校验，见 §6/`docs/13` §5）；每次成功 `apply` 递增。

## 3. Envelope

Stream 条目字段（避免大字段膨胀，payload 单独存放或直接作为字段）：

```
v=1
taskId=...
forkId=...
type=order.enrich
seq=42
attempt=1
payload=<base64/cbor bytes>          // 或 payloadKey 指向 HASH
submittedAt=169...
deadline=169...                      // 可选
traceparent=...
tags=...
```

- payload 编码由 handler registry 中的 `inputType` 决定（CBOR 默认）。
- 不传 Java 类名、不传 handler 代码；只传 `typeId`。
- **禁止 Java 原生序列化**。

## 4. TaskBackendOps 映射

| TaskBackendOps | Redis 实现 |
|---|---|
| `claim` | `XREADGROUP GROUP ... STREAMS ... >` |
| `renew` | `XCLAIM ... JUSTID` 重置 idle |
| `ack` | `XACK`（可选 `XDEL`） |
| `nack` | 延迟副本 / DLQ / 原消息 ack |
| `snapshot` | 按投影读：fork hash（必读）+ 指定 task 字段（转换路径，单字段 `HGET`）；全量仅 status/收尾 |
| `apply` | 一条 Lua：REQUIRED 时校验 version，应用 plan，递增 version（SKIP 免比对） |
| `results` | `LRANGE` + 客户端按 sequence 排序 |
| `schedule` | `ZADD delayed` + `HSET delayed:data` |
| `watch` | `SUBSCRIBE` fork events；失败时轮询 |
| `publish` | `PUBLISH` fork events |

## 5. claim / renew / ack

```
XREADGROUP GROUP iw2:{orders}:group <instanceId>
           COUNT 1 BLOCK <claimTimeoutMs>
           STREAMS iw2:{orders}:stream >
```

- 优先级分道：stream 按 lane 分开（`iw2:{q}:stream:high|normal|low`，同 slot），consumer group 按 lane 建；worker claim 按 high→normal→low 顺序短超时轮询，高优先分道持续有货时低分道可能饿死。
- consumer name：`instanceId`（pod 名 + 随机后缀）。
- 同一 consumer group 的节点必须使用相同 handler registry fingerprint。
- 每个 worker 有一个 renewer 调度器，每 `visibilityTimeout / 3`：

```
XCLAIM iw2:{orders}:stream iw2:{orders}:group <instanceId> 0 <id> JUSTID
```

批量 pipeline。`XCLAIM` 重置 PEL 的 idle time；不续期则租约到期。

- ack 由 `StandardTaskBroker.complete(Completion)` 在生命周期钩子之后调用；Redis 只执行
  `XACK`。

## 6. apply（核心原子边界）

`RedisTaskBackendOps.apply` 必须是一条 Lua 脚本——`guard=REQUIRED` 时脚本头校验 version（下）；`guard=SKIP`（完成类）跳过 version 比较，脚本内仍校验 attempt 与终态（`STALE`/`DUPLICATE` 直接返回，不算冲突），计数用 `HINCRBY` 原子增量、settle 在递减后同脚本判定（见 `docs/13` §5）：

```lua
-- KEYS[1] = fork hash
-- ARGV[1] = expectedVersion
-- ARGV[2] = 编码后的 plan（或按 mutation 类型展开）
local v = tonumber(redis.call('HGET', KEYS[1], 'version') or '0')
if v ~= tonumber(ARGV[1]) then
  return redis.error_reply('CONFLICT')
end

-- 按 plan 执行：
--   CreateFork    -> HSET fork hash（仅当 version=0）
--   Enqueue       -> XADD stream
--   SetTask       -> HSET tasks hash
--   AppendResult  -> RPUSH results list
--   UpdateFork    -> HINCRBY / HSET fork hash
--   WriteDeadLetter -> XADD dlq
--   LinkChild     -> SADD children + 父计数
--   CancelSubtree -> 递归标记（限制深度）

redis.call('HINCRBY', KEYS[1], 'version', 1)
return 1
```

- 所有 key 必须同 slot；脚本只做状态判断与写入，不做网络/大对象操作。
- 结果 bytes 先编码再进脚本。
- 如果脚本中途失败，Redis 不会自动回滚；脚本应在执行前完成所有校验，
  或使用补偿标记。设计上要求 plan 的 mutation 不会在运行时因类型错误失败。
- `StandardForkLedger` 收到 `CONFLICT` 后重新 `snapshot`、重算 plan、有限次重试。

### 6.1 submit plan

`StandardForkLedger.onSubmit` 生成：

```
CreateFork(spec)                         // 仅首次
UpdateFork(pending+1, submitted+1, sequence)
SetTask(taskId, QUEUED, sequence, idempotencyKey)   // task 记录（不含 payload）
Enqueue(envelope)
```

Redis `apply` 中：

```lua
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'OPEN' then return redis.error_reply('FORK_CLOSED') end
local submitted = tonumber(redis.call('HGET', KEYS[1], 'submitted') or '0')
if submitted >= maxTasks then return redis.error_reply('FORK_FULL') end

local seq = redis.call('HINCRBY', KEYS[1], 'nextSequence', 1)
redis.call('HINCRBY', KEYS[1], 'submitted', 1)
redis.call('HINCRBY', KEYS[1], 'pending', 1)
redis.call('HSET', KEYS[3], ARGV[1], ARGV_TASK_RECORD)   -- tasks hash: QUEUED
redis.call('XADD', KEYS[2], '*', unpack(ARGV_ENVELOPE))
return seq
```

`apply` 脚本先执行 `CreateFork` 的 `HSETNX`（写入 OPEN、version=0），再执行上面的
校验/提交片段；因此 state 一定存在。`seal()` 对空 fork 直接 DONE。

### 6.2 onStart plan

`StandardForkLedger.onStart` 生成 `SetTask(RUNNING, attempt, owner)`；
Redis 的 `apply` 校验：

```lua
local forkState = redis.call('HGET', KEYS[1], 'state')
if forkState == 'CANCELLED' then return 'SKIP_CANCELLED' end

local t = cjson.decode(redis.call('HGET', KEYS[2], ARGV[1]) or '{}')
if t.state == 'SUCCEEDED' or t.state == 'FAILED'
   or t.state == 'CANCELLED' or t.state == 'DEAD_LETTERED' then
  return 'SKIP_TERMINAL'
end
if tonumber(t.attempt) > tonumber(ARGV[2]) then
  return 'SKIP_STALE'
end
```

重投递时 attempt 由 worker 计算：`max(envelope.attempt, deliveryCount)`。
terminal / stale 的投递直接 `XACK`，不执行。

### 6.3 complete plan

`StandardForkLedger.onSucceed` 生成：

```
SetTask(SUCCEEDED, attempt, finishedAt)
AppendResult(sequence, resultBytes)
UpdateFork(succeeded+1, pending-1)
UpdateFork(DONE, settledAt)        // 条件：SEALED 且 pending == 0
```

Redis `apply` 中：

```lua
local t = cjson.decode(redis.call('HGET', KEYS[2], ARGV[1]) or '{}')
if t.state == 'SUCCEEDED' then return 'DUPLICATE' end
if tonumber(t.attempt) ~= tonumber(ARGV[2]) then return 'STALE' end

redis.call('HSET', KEYS[2], ARGV[1],
  cjson.encode({state='SUCCEEDED', attempt=ARGV[2], finishedAt=ARGV[5]}))
redis.call('RPUSH', KEYS[3], ARGV[3])
redis.call('HINCRBY', KEYS[1], 'succeeded', 1)
local pending = redis.call('HINCRBY', KEYS[1], 'pending', -1)

if pending == 0 and redis.call('HGET', KEYS[1], 'state') == 'SEALED' then
  redis.call('HSET', KEYS[1], 'state', 'DONE')
  redis.call('HSET', KEYS[1], 'settledAt', ARGV[5])
  redis.call('PUBLISH', KEYS[1] .. ':events', 'settled')
end
return 'OK'
```

然后 `StandardTaskBroker.complete(completion)` 执行 `XACK`。

### 6.4 retry plan

`StandardForkLedger.onRetry` 生成：

```
SetTask(READY, attempt+1, error, visibleAt)
```

Redis `apply` 在同一脚本中：

1. 校验 attempt；
2. 写 tasks hash 的状态/error；
3. `ZADD delayed dueAt delayId` + `HSET delayed:data delayId nextEnvelope`；
4. 递增 version。

```lua
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[2], ARGV[3])
```

`pending` 不变。原消息由 `ack` 丢弃。

### 6.5 fail plan

`StandardForkLedger.onFail` 生成：

```
SetTask(FAILED/DEAD_LETTERED, attempt, error)
WriteDeadLetter(envelope, error)
UpdateFork(failed+1, pending-1)
UpdateFork(DONE, settledAt)        // 条件：SEALED 且 pending == 0
```

Redis `apply` 在同一脚本中写 tasks hash、`XADD dlq`、更新计数、settle。
这样 A13 的“DLQ 与 onFail 不一致”缺口由 `apply` 的原子性解决。

### 6.6 seal / link / cancel

- `seal`：`UpdateFork(SEALED)`；若 `pending == 0` 同 plan 置 `DONE`。
- `link`：`LinkChild(child)` + 父 `pending++/links++` + 子 `parent`；同 plan。
- `cancel`：`UpdateFork(CANCELLED)` + `CancelSubtree`；Lua 递归 children，
  限制深度；`PUBLISH` 事件由 `TaskBackendOps.publish` 或 plan 内完成。
- 单任务取消：`SetTask(CANCELLED)` + `pending--`（若未开始），
  `cancelRequested` 供 in-flight 检查。

## 7. snapshot / results / join

### 7.1 fork hash 字段

```
version      乐观锁版本（结构类校验用）
state        OPEN | SEALED | DONE | CANCELLED
pending      义务数（任务 + link）
submitted
nextSequence 单调序列（join 结果排序）
succeeded
failed
cancelled
links
createdAt
settledAt
parent      父 forkId（可选）
maxTasks
resultMode
```

`snapshot(fork, projection)` 按投影读取并返回不可变快照：转换路径只读 fork hash + 指定 task 字段；`SnapshotProjection.full()` 才一次性读 fork hash、tasks hash、children set、results 长度（仅 `status()`/join 收尾语义）。未知 fork 返回 `version=0` 空快照，投影同样适用。
**投影读要求**：状态转换路径禁止全量读 tasks hash（O(n)/步），`snapshot` 应按投影返回（fork 计数/状态 + 本步 task 记录）；上文的全量读仅为 `status()` 与 join 收尾的语义定义。完成类转换对 fork `version` 的依赖可弱化（原子增量 + attempt 校验），结构性转换保留版本校验，以压测为准（见 `docs/13` §4）。

### 7.2 join 等待算法

```
snapshot = ledger.snapshot(forkId)
if snapshot.terminal: return build(snapshot)

subscription = signalBus.subscribe(channel)
snapshot = ledger.snapshot(forkId)        // 先订阅再读，避免丢唤醒
if snapshot.terminal: return build(snapshot)

loop until deadline:
    await signal or pollInterval
    snapshot = ledger.snapshot(forkId)
    if snapshot.terminal: return build(snapshot)

return partial(TIMED_OUT, snapshot)
```

- pub/sub 可能丢消息，因此有 `joinPollInterval`（默认 2s）兜底。
- `watch` 默认 no-op 时，直接轮询。
- join **不删除** fork；多个等待者可同时 join；retention 到期后返回 `EXPIRED`。
- 结果按 `sequence` 排序：`LRANGE results` 后解码并排序。

### 7.3 结果存储

- 仅在 `resultMode != NONE` 时 `RPUSH`。
- 上限：`maxResultBytes` / fork `maxTasks`；超限 fatal，避免单个结果打爆 Redis。
- `PER_TASK` 预留：任务终态在 `apply` 的 Lua 脚本内 `PUBLISH`（同一脚本，订阅者再读 ledger 必见终态），
  频道 `fork:<forkId>/task:<taskId>/settled`、payload 只带 taskId/state；`TaskHandle` 等待后
  从 tasks hash 读取状态/结果引用。publish 路径本期预留实现，subscribe/句柄是否进首版待议。

## 8. 延迟重试提升

scheduler = engine 后台的一个**周期提升循环线程**（`schedulerEnabled=true` 时启动）。Redis 本身没有定时器、到期不会自动搬运，必须有人周期性检查延迟 ZSET 并把到期副本搬回 stream。**默认由主 producer 层拉**：producer 副本可多开提升循环（多开也安全，Lua 原子保证一份副本只提升一次，空轮询成本可接受），这样主 producer 不再是单点。暂定如此；将来空转成本出问题，再加选主锁只留一个拉取者，接口不变。循环体：

```lua
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 50)
for _, id in ipairs(ids) do
  local env = redis.call('HGET', KEYS[2], id)
  if env then
    redis.call('XADD', KEYS[3], '*', unpack(cjson.decode(env)))
    redis.call('HDEL', KEYS[2], id)
  end
  redis.call('ZREM', KEYS[1], id)
end
return #ids
```

- `schedulerEnabled=true` 的节点都运行；Lua 原子性保证同一条只提升一次。
- 如果集群里没有 scheduler 节点，延迟重试不会前进；运维文档必须强调这一点。

## 9. 崩溃与 reclaim

- worker 崩溃：renewer 停止，PEL 中条目 idle 超过 `visibilityTimeout`。
- 任一 worker 可周期性执行：

```
XAUTOCLAIM iw2:{orders}:stream iw2:{orders}:group <instanceId>
           <visibilityTimeoutMs> 0-0 COUNT 10
```

- 被 reclaim 的消息排入本 worker；delivery count 增加；`onStart` 用 attempt fencing。
- 若 delivery count 超过 `maxDeliveries`：`StandardForkLedger.onFail` 生成失败 plan，*（状态：旋钮已在 `RedisBackendConfig` 中存在但 claim 路径尚未读取——接线或删除待定，见 `08` A14）*
  `apply` 写 DLQ + 计数，然后 `XACK`。
- 不需要手动恢复 API。

## 10. 滚动升级与 handler 版本

- `meta` hash 保存 registry fingerprint。Engine 启动时比对，不一致 fail-fast。
- 升级策略：
  1. **oneshot 为常态时无升级问题**：每次 spawn 的 Job Pod 以当时模板镜像启动，天然是最新版；
2. **PERMANENT 默认 B（先退役 drain、再换新）**：给旧 worker 置退役状态（`retire()`，不再 claim、
     干完在途自退，进程内即线程终结），新版本以新 worker 补位——实际部署形态（Deployment 减容/
     滚动更新如何配合）未定，滚动升级完整方案再议；
  0. **发布顺序（前置）**：主 producer 总是先发布——新版主 producer 先起并更新队列 meta 指纹，
     再退役旧 worker、起新 worker（meta 写入者规则见 `01` §5.4）。
  3. 契约大改时换新类型名（如 `order.enrich2`），新旧类型并存注册，作为 A 方案保留。
- consumer group 名称可携带版本（`iw2:{orders}:group:v2`），避免新旧节点争抢不兼容消息。

## 11. 运维

**Redis 要求**

- Redis 6.2+（`XAUTOCLAIM`）；推荐 7.x。
- AOF 必须开 `always`（`everysec` 有最多约 1 秒的丢写窗口，与"不丢任务"的定案冲突）：
  已确认的提交也可能在故障中丢失。**定案（用户）**：开 `appendfsync always`（最简单的强持久做法，代价是全机写吞吐下降）。注意它只覆盖单机崩溃窗口；主从切换的复制窗口另外在关键写（`criticalWrite=true` 的 submit/seal `apply` 后）执行 `WAIT <n> <超时>` 等副本确认，两者叠加才完整。

**配置归属（别混）**：`appendfsync` 是 Redis 服务端配置文件（`redis.conf`）的运维项，库代码至多启动时 `CONFIG GET` 后告警、不替你改；`WAIT` 的副本数/超时是 `RedisTaskBackendOps` 的后端配置（默认等 1 个副本），core 只标记哪些 plan 是关键写、不写死任何 Redis 参数。哨兵连接参数（master 名、哨兵节点列表）同样是后端配置经客户端设置传入。详见 `08-atomicity-and-invariants.md` §3。

**故障切换测试（延期定案，2026-12-16）**：真哨兵故障切换测试（Testcontainers 三哨兵 + 副本提升）刻意不进测试套件。在 CI 里编排确定性切换时序慢且不稳定，收益不成比例：它要证明的故障模式已由 CLIENT PAUSE 分区用例、AOF/在线重启混沌用例与上面的关键写 `WAIT` 语义覆盖。待真正运维多节点哨兵部署、或发生真实切换事故后再议；在此之前登记册把 F5 标为延期（deferred）而非已覆盖。
- Redis Cluster：hash tag 已保证同 slot；每队列一个 slot，按队列分片。
- 连接池：同一 Redis 的多 engine 共享一个客户端/连接池（逻辑隔离只靠 queue 前缀），勿每 engine 各建一池（见 `docs/13` §6）。
- 内存：stream 积压 + PEL + fork 状态/结果；必须设置 fork retention 与结果上限。

**监控**

- `XLEN stream`、`XPENDING`（min/max id、consumer、idle）、`XINFO GROUPS`（lag）；
- delayed ZSET 长度与最早 dueAt；
- DLQ 长度；
- fork open/pending 数与 join 等待时长；
- reclaim 次数、delivery count 分布；
- `apply` 冲突次数（版本竞争）。

**Stream 清理**

- 不要在仍有 pending 时盲目 `MAXLEN`/`XTRIM`；先 reclaim/ack，确认 PEL 后再清理。
- 推荐不自动 trim，靠 ack + 监控；或使用保守上限并配合告警。

**自动扩缩容**

- v2 core 只定义 `WorkerBackendOps` 接口、不依赖 K8s 客户端；可选模块 `task-engine-k8s` 提供真实现（两种 kind 都是 Job-per-worker 建 Pod，差别只在 Pod 内 loop 是否常驻），或装 `NoOpWorkerBackendOps` 交给外部扩缩（如 Deployment + KEDA/HPA）。两种队列形态用同一份 worker 程序表达：
  常驻队列用长驻 worker（`EAGER + PERMANENT`，可由库内后端增减 Job、也可外部托管 Deployment）；大任务队列按 backlog 拉起
  oneshot Job（`LAZY + ONESHOT`，单任务单 Pod）。缩容时先 `pause`/drain，
  让在途任务完成。进程内槽位管理见 `01` §5.2。

**安全**

- Redis 不暴露公网；TLS + ACL；每个 engine 独立前缀；只允许受信 producer。
- payload 使用 allow-list codec，禁止多态反序列化。
- 对 payload/result 大小、fork maxTasks、retention 设置硬上限。

## 12. 保证与限制

**保证**

- at-least-once；终态任务不会因重投递被重复记账（fencing）。
- 不变量：ack 之前，任务终态或下一份持久副本已经存在。
- fork 仅在 pending 归零后 settle；join 幂等、可重复。
- worker 崩溃后由租约 reclaim，无需人工恢复。
- `apply` 的版本校验保证 plan 原子；冲突由 core 重算。

**不保证**

- exactly-once；
- 严格 FIFO / 公平；
- 跨队列原子性；
- pub/sub 可靠投递（有 poll 兜底）；
- Redis 整体不可用时的可用性（依赖 Redis HA）；
- 时钟完全同步（关键顺序依赖 Redis 原子操作，不依赖节点时钟）。

## 13. 需要混沌测试覆盖的窗口

| 场景 | 期望 |
|---|---|
| 执行成功、apply 已写、ack 前崩溃 | 消息重投；onStart 见终态 → ack，不重复记账 |
| 延迟副本已写、ack 前崩溃 | 延迟消息提升后多执行一次；结果仍只记一次 |
| worker 长时间 GC / 暂停 | 租约被他人 reclaim；原结果被 fencing 丢弃 |
| Redis 主从切换 / 短暂不可用 | 客户端重试；至少一次；fork 不丢（AOF） |
| 取消与成功并发 | 终态 first-writer-wins，只记一次 |
| 子 fork 与父 fork 同时 settle | 父仅在子 link 完成后 DONE |
| retention 到期后 join | 返回 EXPIRED，不抛未定义异常 |
| 并发 submit/complete 版本冲突 | 一个 apply 成功，另一个重读 snapshot 后重试 |

## 14. K8s worker 拉起：自定义模板 + PERMANENT 自愈

`K8sWorkerBackendOps` 把每个 worker 建为一个 Job（每 worker 单元一个，两种 kind 皆然）。

**自定义模板（v1 对等）。** `K8sWorkerConfig.templateYaml`（builder：`.templateYaml(...)` 或 `.templateFromConfigMap(client, ns, cm, key)`——v1 风格的 ConfigMap 自加载）提供一个基础 `PodTemplateSpec`。backend 在其上叠加：`TASKENGINE_QUEUE/KIND/WORKER_ID` + config/spec env（模板 env 保留作默认，己方按名胜出）、解析后的 worker 镜像/command，以及 `iw2-*` labels（模板 labels/annotations 保留，己方胜出）。模板其余部分透传：resources、volumes、serviceAccountName、nodeSelector/affinity/tolerations、initContainers，以及非 `worker` 容器。无模板时 Job 与历史上的程序化构造完全一致。

**PERMANENT 自愈（1+2）。**
1. Pod 层：PERMANENT Job 使用 `restartPolicy: OnFailure` + `backoffLimit = K8sWorkerConfig.permanentBackoffLimit`（默认 6），故崩溃容器就地重启，Pod 反复失败由 Job controller 重试。ONESHOT 保持 `Never`/`0`——已完成或崩溃的一次性 worker 永不被静默重跑（at-least-once 是 broker 的职责，不是 Job 的）。
2. 控制面：`WorkerSupervisor` 对 `workerOps.list()` 跑 5s reconcile 循环——handle 已消失、或其 Job 报告 STOPPED/LOST（Failed 条件，或 failed>0 且无活跃 Pod，在 `toInfo` 中映射为 `WorkerState.LOST`）的槽位被丢弃并重估需求，故在另一进程中死亡的 worker（节点丢失、Job 失败超过 backoffLimit）会被重新拉起。同一循环对本地线程 backend 无害，其 `list()` 已反映线程存活状态。

测试：`K8sTemplateAndRestartTest`（模板合并优先级、分 kind 的 restart policy/backoff、Failed→LOST）与 `WorkerReconcileIntegrationTest`（集群中消失的 worker 被 reconcile 并重新拉起）。
