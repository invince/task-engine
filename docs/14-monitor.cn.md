# 14 - Monitor backend（第三个 BackendOps）

> v1 有一个 monitor 组件（任务生命周期统计持久化以供查询）；
> v2 起初退化为仅进程内 Micrometer 计数器
> （`MetricsLifecycle`，spring-boot-starter）加时点式 `BrokerStatus`。
> 本章按既有模式把缺失的一块补回为**第三个聚合 backend 组件**：一个 backend
> 聚合该层需要的全部实现（`TaskBackendOps`、`WorkerBackendOps`），
> 代码对各实现分别调用。

## 1. 形态

```
EngineBackend (aggregate)
├── taskOps()     TaskBackendOps     storage + delivery (existing)
├── workerOps()   WorkerBackendOps   worker provisioning (existing)
└── monitorOps()  MonitorBackendOps  monitoring event store (new, default NoOp)
```

- `EngineBackend.monitorOps()` 是**默认方法**，返回
  `NoOpMonitorBackendOps`，因此既有自定义 `EngineBackend`
  实现无需改动即可编译。
- `StandardEngineBackendFactory.of(taskOps, workerOps, monitorOps)`
  （以及便利重载 `of(taskOps, monitorOps)`）构建标准聚合体；
  旧的 1/2 参数重载以 NoOp monitor 委托。
- `StandardAdapters.Backend.close()` 关闭全部三个组件。
- `LocalTaskEngines.local(..., monitorOps)` 是本地快捷入口。

## 2. 植入生命周期（不新增引擎路径）

监控**不是**一条新的引擎执行路径。当聚合 backend 携带非 NoOp 的 monitor store 时，
`EngineImpl` 把 `MonitorLifecycle` 拼接为第一个 engine 级 `TaskLifecycle` 钩子。
`MonitorLifecycle`（core，`lifecycle` 包）把钩子翻译为事件：

| Hook | MonitorEventKind |
|---|---|
| `onSubmitted` | SUBMITTED（producer 侧） |
| `beforeExecute` | STARTED |
| `onRetry` | RETRIED（带错误类/消息、时长） |
| `onFailure` | DEAD_LETTERED（终态；错误在此记录） |
| `afterExecute` SUCCEEDED→SUCCEEDED, CANCELLED→CANCELLED, FAILED→FAILED | 终态，带时长 |
| `afterExecute` RETRY_SCHEDULED / DEAD_LETTERED | 跳过（上面已发；去重同样可覆盖） |

继承自 `docs/10` 的语义：

- 钩子失败由 `LifecycleChain` 隔离；`MonitorLifecycle`
  额外吞掉 `record()` 失败。**monitor 故障永远不能令任务失败、重试或丢失**——监控纯属观测。
- 崩溃会丢失在飞的钩子事件（与任何钩子相同）。ledger 仍是事实来源；
  该 store 是其可查询副本。`BrokerStatus`
  仍是实时时点视图；monitor store 是历史。

不经过聚合体也可显式接线：
`List.of(new MonitorLifecycle(ops, queue))` 作为 engine 钩子。

## 3. SPI

```java
public interface MonitorBackendOps extends AutoCloseable {
    void record(MonitorEvent event);                 // idempotent on (queue,taskId,attempt,kind)
    List<MonitorEvent> list(MonitorQuery query);     // newest first, capped 10_000
    MonitorSnapshot snapshot(String queue, Instant since);
    default long purge(String queue, Instant before) { return 0; }
}
```

`MonitorEvent` **不携带 payload/result**——只有 id、type、attempt、kind、
错误类型/消息（截断 1024）、occurred/started 时刻、时长
（N/A 时为 -1）。监控不得变成第二份数据存储。

`MonitorSnapshot`：按 `(typeId|kind)` 计数、终态计数、终态事件的平均/最大
时长、错误计数。它是 Micrometer 计数器的可查询对应物；两者可共存（计数器 = 实时抓取，store =
历史/审计）。

代码中直接访问（按聚合分别调用）：

```java
backend.monitorOps().snapshot(queue, since);
engine.monitorEvents(new MonitorQuery(queue, null, MonitorEventKind.DEAD_LETTERED, null, 100));
```

（`EngineImpl.monitorOps()/monitorSnapshot()/monitorEvents()` 委托给聚合 backend。）

## 4. 实现

| Module | Class | Notes |
|---|---|---|
| `monitor/monitor-local` | `InMemoryMonitorBackendOps(maxEvents=100_000)` | dedupe map + 有界 list，最旧者淘汰；退出即失。供测试/本地/开发。 |
| `monitor/monitor-jdbc` | `JdbcMonitorBackendOps(DataSource[, table])` | 纯 JDBC，持久化 `iw_monitor_event`（同 v1）；`createSchema()` 执行内置 `schema.sql`。 |

### 4.1 JDBC 表（`iw_monitor_event`）

```sql
CREATE TABLE iw_monitor_event (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue VARCHAR(128) NOT NULL, task_id VARCHAR(128) NOT NULL, fork_id VARCHAR(128),
  type_id VARCHAR(128) NOT NULL, attempt INT NOT NULL DEFAULT 0,
  kind VARCHAR(24) NOT NULL, error_type VARCHAR(256), error_message VARCHAR(1024),
  occurred_at TIMESTAMP NOT NULL, started_at TIMESTAMP, duration_nanos BIGINT NOT NULL DEFAULT -1,
  UNIQUE (queue, task_id, attempt, kind)   -- idempotency / dedupe
);
CREATE INDEX ix_monitor_query ON iw_monitor_event (queue, occurred_at);
CREATE INDEX ix_monitor_type  ON iw_monitor_event (queue, type_id, kind);
```

- **去重**靠唯一约束；重复插入以 SQLState `23*` 失败，
  `record()` 将其视为成功无操作（可移植于 PG/MySQL/H2/SQLite——不使用方言特有的 `ON CONFLICT`）。
- 方言注意事项：`GENERATED ALWAYS AS IDENTITY` 面向 H2/PG 风格
  数据库；MySQL 需要 `AUTO_INCREMENT`（一行 DDL 改动）。
  `list()` 的 `LIMIT ?` 面向 H2/PG/MySQL；SQL Server 需要 `TOP (?)`。
  保留期通过 `purge(queue, before)` 实现；大安装量可按时间分区/删表（同 `docs/11` §11 的指引）。
- 每个事件在 worker 线程上一次插入。吞吐极高时，
  在包装实现内部批处理/异步入队是预期的演进方向（届时 `list/snapshot` 为最终一致——须在该实现上注明）。

## 5. 测试

- Unit：`MonitorLifecycleTest`（core）——钩子→事件映射、store 故障
  隔离；`InMemoryMonitorTest`——去重、快照计算、淘汰、
  purge；`JdbcMonitorTest`（H2）——同一契约对真实数据库验证。
- Integration：`MonitorIntegrationTest`（conformance）——真实本地 engine
  加聚合 monitor（内存与 JDBC/H2）：submit×3、一次
  重试后成功、一次死信；断言 SUBMITTED/SUCCEEDED/RETRIED/
  DEAD_LETTERED 计数、错误捕获，以及经 `EngineBackend` 聚合的重复 record 去重。

## 6. Admin API（只读，actuator）

挂在现有 `taskengine` actuator 端点下（`task-engine-admin` 模块）：

```
GET /actuator/taskengine/monitor/{name}?since=&kind=&typeId=&limit=&format=
```

一个读操作返回完整报告（selector 只能表达路径段，单一 `/monitor/{name}` 操作避免映射歧义）：

| 参数 | 默认 | 约束 |
|---|---|---|
| `since` | 24 小时前 | ISO-8601 instant；非法 → 400 |
| `kind` | 全部 | `MonitorEventKind`（不区分大小写）；非法 → 400 |
| `typeId` | 全部 | |
| `limit` | 20 | HTTP 面夹到 [1, 500]（后端上限仍为 10k） |
| `format` | `full` | `summary` 不返回事件 |

响应：`{engine, queue, monitorWired, since, generatedAt, snapshot{terminal, errors,
avgDurationMs, maxDurationMs, counts[{typeId, kind, count}]}, events[{taskId, forkId, typeId,
attempt, kind, errorType, errorMessage, occurredAt, startedAt, durationMs}], eventsTruncated}`。

- `monitorWired=false` 表示未接 monitor store（全零、无事件），以便与「没有事件」区分。
- 命中 `limit` 时 `eventsTruncated=true`（向后台请求 `limit+1` 判断）；增量消费用 `since` 再查。
- **只读**：仅 GET。`purge`（删除操作）只留在 Java API、不经 HTTP 暴露；将来若有 HTTP 写操作，
  归入带审计的 opt-in `taskengineMutations` 端点。
- 事件永不含 payload/result（见 §3）。计数按 `(typeId, kind)` 排序。
- 测试：`TaskEngineAdminMonitorViewTest`（NoOp 报告、过滤、limit/截断、summary、since 窗口、
  未知 engine → 404、非法 kind/since → 400）。
