# 13 - 高并发：锁、投影读、version 与存储上限

> 本文汇总高并发结论（与 `01` §4.0/§5 配套阅读）。
> 前提画像：生产约 50 个 pool，Redis 模式只有 1 个主 pool（量小），其余为 JVM 内本地 pool，
> 任务最终入库。本文是**前瞻设计**：当前量级下不构成问题，但接口必须现在定对，
> 深层优化以压测为准（见 §9）。规范性条文在 `01` §4.0，本文解释原因与代价。

## 1. 基本模型（fork / state / pending）

- **Fork** = 一次 fork/join 的批次作用域：`OPEN`（收任务中）→ `SEALED`
  （已关门）→ `DONE`（pending 归零后终态）或随时 `CANCELLED`。
- **pending** = 数字：该 fork 里未终态任务数（+ 扩展期的子 fork link 数，v2.0 只计任务）。
  重试中的任务仍计入（join 不假空闲）；`seal` 后 pending 归零即 settle。
- **fork 头计数读频**（`01` §3.7、`03` §7.1）：`pending`、`state` 每转换 + join 轮询必读；
  `version` 结构类读；`submitted/nextSequence` 每次 submit；`succeeded/failed/cancelled`
  只写增量、收尾/join 时读。
- **task hash（状态表）**：Redis `fork:{id}:tasks` 一 task 一 field（状态/attempt/错误/序号/
  幂等键），不存 payload（在 stream）、不存结果值（在 results）。作用：按 taskId 查状态、
  fencing 比对、去重、拼 join 失败列表，随 fork retention 整组删除。

## 2. 锁模型：单 fork 一把锁，只锁写

- **一把锁罩住 fork 头**：pending 更新、state/seal、计数、settle 判定全在同一原子边界。
  不能拆两把（pending 一把、state 一把会重现 §3 的 seal 竞态）。数据布局上 pending 是独立字段，
  同步域与 fork 头共享。三后端分别为：本地 `ForkRecord.lock`、Redis Lua 串行执行、
  JDBC fork 行锁。粒度是单个 fork，多 fork 互不阻塞。
- **只锁 update**：join 的读与等待不持锁。读快照要求瞬时一致（state+pending+version 同瞬间），
  本地读时短暂拿锁拷贝即放，Redis/JDBC 靠单命令/单行 SELECT 天然一致；等待循环在锁外。
- **读不需要强一致**：join 轮询晚几毫秒无所谓——最终翻 DONE 的是锁内判定
  （sealed && pending==0），不是锁外读到的旧值。未 seal 时 pending=0 也不会误判完成。
- **死锁边界**：同线程重入靠 `ReentrantLock`；临界区只做字段增减，不跑 handler、不阻塞回调
  （settle 通知在锁外）；跨 fork 操作（扩展启用时的 link 父子、cancel 子树）用全局固定锁序（`08` A9/A10）。

## 3. seal 竞态

seal 与 submit 并发：谁先进原子边界谁生效。submit 先赢 → seal 只关门（`SEALED`，等这个
任务再 settle）；seal 先赢 → submit 抛 `ForkClosedException`，不悄悄入队。
危险时序是“读 OPEN/pending=0 后被 submit 插队、fork 已 DONE 任务才入队”——
原子边界（Redis Lua 判 state、本地锁、JDBC `WHERE state='OPEN'`）消除这个窗口。
注意 `join()` 默认自动 seal：还有别的线程在提交时，协调者用显式 `seal()` 或 `autoSeal=false`。

## 4. snapshot 投影读（问题 1，已定案）

每次转换都要 snapshot（`LedgerPolicy` 纯函数吃快照），但 90% 只需 fork 头 + 单条 task：

| 触发 | 需要 fork 的 | 需要 task 的 |
|---|---|---|
| onSubmit | state、submitted/maxTasks、nextSequence | 按幂等键查存在性 |
| onStart | state（CANCELLED?） | 本条（终态？attempt？） |
| onSucceed/onRetry/onFail | 计数、state（settle） | 本条（attempt/终态） |
| seal | state、pending | 无 |
| 单任务 cancel | state | 本条 |
| fork.cancel | state | children 集合（少有全量） |
| join 轮询 | 计数、state/version | 无（收尾组装才全量） |

接口已改 `01` §4.0：`snapshot(fork, SnapshotProjection)`，工厂 `forkOnly()/task(id)/full()`；
单参重载保留 `full()` 仅供 status/join 收尾。转换路径全量读 tasks 是 O(n)/步，
大 fork 下禁止作为默认路径（`03` §7.1）。apply 内重读校验（见 §5）与投影读不矛盾：
apply 不信任快照，在原子边界内重新判 state/attempt。

## 5. version 与 guard（问题 2）

- version 是 fork 头的乐观锁计数：**每次 apply 成功 +1**（guard=SKIP 也递增只免比较），
  失败不递增；claim/renew/ack/延迟提升不改变它。
- 冲突范围只是 **fork 头可变字段**（state/计数/nextSequence/maxTasks/links）。
  task 记录按 taskId 分条，A/B 处理不同 task 在 task 级零冲突（重投递由 attempt fencing 管）。
- 按转换拆 guard（`01` §4.0）：结构类（create/submit/seal/link/fork.cancel）`REQUIRED`
  版本校验，冲突 → 投影重读、重算、有限次退避；完成类（onStart/onSucceed/onRetry/onFail、
  单任务 cancel）`SKIP`——计数靠 apply 内原子增量、条件不符返回领域结果
  （`STALE`/`DUPLICATE`/`SKIP_*`）、settle 在递减后同脚本判定，零冲突重试。
- sequence 只在 submit 分配，完成类不抢号。观察：`worker.apply.conflicts` 只记 REQUIRED。
- 原则不变：pending 是单独的原子增量字段，读容忍旧值，锁内判定说了算（§2）。

## 6. Redis 负载

- 每 attempt 往返：submit 1 次 apply，worker claim/onStart/完成/ack 各 1，续租批量 pipeline。
  已收敛到目标值。同 fork 高并行时开销在串行排执行，不是错误。
- **结构上限**：一队列同 slot，全部 Lua 由单个 Redis 线程串行执行。超量级只能拆队列
  （多 engine + 路由；同一队列不拆 slot），或换后端。
- **AOF**：`appendfsync everysec` 默认（崩溃最多丢约 1 秒已确认写）；`always` 吞吐腰斩，
  只给强持久队列。丢写窗口见 `08` §3。
- **内存**：stream 条目 ack 后仍保留到 trim；results/DLQ 各一份副本；靠 `NONE` 模式、
  retention、`maxResultBytes`、trim 控制。
- **连接池**：同 Redis 多 engine 共享一个客户端/连接池，backend 只按 queue 分命名空间。
- **批量 submit**：每次一 apply 是当前形态；大批量可用一个 plan 带多条 `Enqueue`
  一次落盘，属实现期优化，压测验证（`04` §1.3）。

## 7. 大 fork 治理：maxTasks 与 chunk

- task 状态表随 fork 内任务数线性增长（每 field 含字典开销，超阈值编码转换后更贵）；
  写入单条 O(1) 不受影响，贵的是存储与（已由投影读消除的）全量读。
- `maxTasks` 是**硬上限**：满了 submit 抛异常，ledger 不自动滚动。调用方拆批：
  预先切片（各 fork 独立 join 后应用层拼接）或流式接近上限主动 seal 开新 fork。
- 类比数据库 partition：分摊单块成本相同；不同在无透明跨块查询，
  聚合在应用/路由层（`RoutedFork`），retention/终态各 fork 独立。
- retention 自 settle 起算（非创建）：DONE 后 task 记录保留完整（重复 join 的失败列表、
  重投递去重、按判断键查询依赖它），到期整组删；未 settle 的 fork 靠上限/告警防泄漏。
  剩余内容见 `01` §3.4（紧凑记录格式）。

## 8. 本地档差异

同一契约在本地版的表现：fork 锁串行 apply、`snapshot` 投影过滤拷贝（改后锁内拷贝量下降）、
投影读同样适用；有界队列 `BLOCK` 时注意生产者与 join 互锁风险见 `02` §9。
本地无跨进程持久化，JVM 退出全丢（定位如此，非高并发问题）。

## 9. 验证门槛与未决项

压测基线（`04` §1.3）：小任务吞吐随并发变化、fork 规模 1k/10k/100k 的内存与 join 时间、
Redis 每任务往返、payload 大小影响。重点指标：`worker.apply.conflicts`（REQUIRED 类）、
单 slot Lua 排队延迟、投影读前后对照。

实测基线（2026-12-13，GB10 主机；极小整数任务；conformance 模块 `EngineBenchmark`；
local = 进程内后端，redis = 同机环回 `redis:7-alpine`，WAIT 0）：

| 后端 | 并发 | fork 规模 | submit | join | 端到端速率 |
|---|---|---|---|---|---|
| local | 1 | 1k | 61 ms | 44 ms | 9,524/s |
| local | 1 | 10k | 404 ms | 947 ms | 7,402/s |
| local | 4 | 1k | 97 ms | 5 ms | 9,804/s |
| local | 4 | 10k | 1,706 ms | 42 ms | 5,721/s |
| local | 16 | 10k | 3,116 ms | 10 ms | 3,199/s |
| redis | 1 | 1k | 2,321 ms | 1,050 ms | 297/s |
| redis | 1 | 10k | 17,919 ms | 2,064 ms | 500/s |
| redis | 4 | 1k | 2,216 ms | 29,753 ms | 31/s |
| redis | 16 | 10k | 20,078 ms | 29,901 ms | 200/s |

观察：local 的 submit 在 fork 锁上竞争（10k 规模下并发越高速率越低）；Redis submit 为每任务一次 Lua apply
（约 500/s，尚未做 bulk pipeline）。

**2026-12-16 重测（graceful-stop 修复后；GB10，同一 harness）：**

| backend | 并发 | fork 规模 | submit | join | e2e 速率 |
|---|---|---|---|---|---|
| redis | 1 | 1k | 4,514 ms | 51 ms | 219/s |
| redis | 1 | 10k | 31,443 ms | 153 ms | 316/s |
| redis | 4 | 1k | 2,242 ms | 7 ms | 445/s |
| redis | 4 | 10k | 24,905 ms | 102 ms | 400/s |
| redis | 16 | 10k | 29,147 ms | 60 ms | 342/s |

**原先并发 ≥4 时 join 劣化（1k 约 30s）的根因**：supervisor 缩容走 GRACEFUL stop，而本地 worker backend
把它实现成 `Thread.interrupt()`。中断落在在途 Redis socket I/O 上，worker 中途崩溃，该投递滞留 PEL 直到
30s visibility timeout 才被回收。证据：`INFO commandstats` 显示 c4 时每任务约 74 次空转
`XREADGROUP`/`XAUTOCLAIM`（c1 约 2 次），fork 时间线显示约 297/300 在 3ms 内完成、最后几个恰好 pending 30s。
修复：GRACEFUL 改为协作式（supervisor 标记槽位停止，worker 完成当前投递后在循环边界退出）；仅 ABORT 中断。
`EnginePerfGateTest` 门槛已按新基线收紧（约 4x 余量）。

**B4（2026-12-16）**：c4/500 下 payload 大小 vs 吞吐：16 B → 397/s、1 KB → 453/s、64 KB → 297/s
（64 KB 约降 30%，来自 codec + Redis 字节数）。join 唤醒：2026-12-16 起 join 在首次快照前订阅 ledger 的 `SignalBus` 并等待通知，
以 `joinPollInterval`（默认 200ms）为轮询兜底上限。local 后端实现了 SignalBus（进程内监听）；
Redis 后端仍为 no-op，故分布式 join 仍是轮询约束（实测 5ms 轮询时平均 23ms、50ms 时 52ms）。
实现 Redis 订阅端是候选改进，尚未做。

**B2**：100k fork 仅保留 benchmark 记录（手动 `EngineBenchmark`）；CI 保留 20k fork 完成测试
（`LocalConformanceTest`，约 13s）。100k 每次 CI 跑太慢太重，不作门槛。

待决：guard 方案的压测验证结论；bulk submit 的 plan 合并；
流式 `ResultSink`（大 fork 结果不全量进内存）；JDBC 大 fork 计数热点 shard
（`11` §11）；task 记录紧凑编码；stream trim 策略与
retention 默认值。

