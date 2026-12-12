# 11 - JDBC / 数据库适配器设计（草案，v2.0 不交付、下一版）

> 前提：`core`、`local`、`redis` 已存在。数据库版不是重新实现 fork/join，
> 而是实现唯一后端 SPI：`JdbcTaskBackendOps`。**用数据库同时承担“通信”和“存储”**。
>
> 数据库版的优势：broker 和 ledger 在同一个数据库里，`apply(plan)` 可以用
> **一个本地事务**完成，不需要 Redis Lua 那种“同 slot + 脚本”约束。
> 代价：吞吐和延迟不如 Redis，fork 计数行可能成为热点。

## 1. 需要实现的 SPI

只实现一个：

```java
final class JdbcTaskBackendOps implements TaskBackendOps {
    // claim / renew / ack / nack
    // snapshot / apply / results
    // schedule / watch / publish
}
```

四个语义接口由 core 提供：

```
StandardEngineBackend.of(new JdbcTaskBackendOps(dataSource))
  ├── StandardTaskBroker
  ├── StandardForkLedger
  ├── StandardDelayScheduler
  └── StandardSignalBus
```

没有 `JdbcTaskBroker` / `JdbcForkLedger`。数据库版不需要按接口拆四个类，
也不需要在 backend 里实现 fork/join 决策；`StandardForkLedger` 负责状态机，
`JdbcTaskBackendOps` 只负责原子落盘。

## 2. 原子边界：apply(plan)

`StandardForkLedger` 读 `snapshot`、用 `LedgerPolicy` 算出 `TransitionPlan`，
再调用 `JdbcTaskBackendOps.apply(plan)`。数据库版必须保证：

- `guard=REQUIRED`（结构类）的 `expectedVersion` 与 `iw_fork.version` 一致，否则抛 `ConflictException`；`guard=SKIP`（完成类）免比对，靠 task 行 attempt 条件 + 计数增量保证（见 `docs/13` §5）；
- 整个 plan 在一个事务内完成；
- 成功时 `version++`，返回 `ApplyResult`；
- 失败时全部回滚，由 core 重新快照/重算/重试（仅 REQUIRED 类走冲突重试）。

```java
ApplyResult apply(TransitionPlan plan) {
    return txTemplate.execute(status -> {
        // CreateFork 必须最先插入；首 plan 的 expectedVersion = 0。
        for (Mutation m : plan.mutations()) {
            switch (m) {
                case CreateFork c    -> insertFork(c.spec());
                case Enqueue e       -> insertTask(e.envelope());
                case SetTask s       -> updateTask(s);
                case AppendResult r  -> insertResult(r);
                case UpdateFork f    -> updateFork(f);
                case WriteDeadLetter d -> insertDlq(d);
                case LinkChild l     -> insertChild(l);
                case CancelSubtree c -> cancelSubtree(c);
            }
        }

        // guard=REQUIRED 才比对 version；SKIP（完成类）免比对、只递增（见 docs/13 §5）
        int updated = plan.guard() == VersionGuard.REQUIRED
            ? jdbc.update("UPDATE iw_fork SET version = version + 1 WHERE fork_id = ? AND version = ?",
                          plan.fork(), plan.expectedVersion())
            : jdbc.update("UPDATE iw_fork SET version = version + 1 WHERE fork_id = ?", plan.fork());
        if (updated == 0) throw new ConflictException();

        return new ApplyResult(plan.expectedVersion() + 1, plan.sequence());
    });
}
```

- 版本校验放在最后也可以：整个事务在 `ConflictException` 时回滚，不会留下部分写入（仅 `guard=REQUIRED` 的结构类计划走该校验）。
- 更严格的实现可以在执行 mutation 前先 `SELECT ... FOR UPDATE` 并校验 version，
  但必须保持同一事务。两种方式都满足 `apply` 契约。
- `CreateFork` 只在 `version=0` 时插入；唯一键冲突同样回滚。

关键点：

- `CreateFork`：首次提交时插入 `iw_fork` 行；未知 fork 的 `snapshot` 返回 `version=0`；
- `submit`：`pending++` 与插入 task 行在同一个事务；
- `complete`：task 终态 + result + `pending--` + 可能 settle 在同一个事务；
- `retry`：task `attempt/visible_at/error` 在同一个事务（pending 不变）；
- `fail`：task 终态 + DLQ + `pending--` + 可能 settle 在同一个事务；
- `link`：child + 父 `pending++/links++` 在同一个事务；
- `cancel`：fork 终态 + 子树标记在同一个事务。

> 这是数据库版最重要的一件事。没有它，分两次事务会出现“task 已插入、pending 未加”
> 或“终态已写、DLQ 缺失”的窗口。该设计由此关闭了跨 SPI 原子边界问题。

## 3. 表结构

最小 schema（字段名可按方言调整）：

```sql
CREATE TABLE iw_fork (
  fork_id       VARCHAR(64) PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  version       BIGINT NOT NULL DEFAULT 0,
  state         VARCHAR(16) NOT NULL,      -- OPEN/SEALED/DONE/CANCELLED
  submitted     BIGINT NOT NULL DEFAULT 0,
  pending       BIGINT NOT NULL DEFAULT 0,
  succeeded     BIGINT NOT NULL DEFAULT 0,
  failed        BIGINT NOT NULL DEFAULT 0,
  cancelled     BIGINT NOT NULL DEFAULT 0,
  links         BIGINT NOT NULL DEFAULT 0,
  next_sequence BIGINT NOT NULL DEFAULT 0,
  max_tasks     INT NOT NULL,
  result_mode   VARCHAR(16) NOT NULL,
  parent_id     VARCHAR(64),
  created_at    TIMESTAMP NOT NULL,
  settled_at    TIMESTAMP,
  expires_at    TIMESTAMP
);

CREATE TABLE iw_task (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  fork_id       VARCHAR(64) NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  type_id       VARCHAR(128) NOT NULL,
  payload       BLOB NOT NULL,
  state         VARCHAR(16) NOT NULL,      -- READY/RUNNING/SUCCEEDED/FAILED/CANCELLED/DEAD_LETTERED
  attempt       INT NOT NULL DEFAULT 0,
  visible_at    TIMESTAMP NOT NULL,
  locked_by     VARCHAR(128),
  locked_until  TIMESTAMP,
  delivery_count INT NOT NULL DEFAULT 0,
  error_code    VARCHAR(64),
  error_message VARCHAR(1024),
  created_at    TIMESTAMP NOT NULL,
  finished_at   TIMESTAMP,
  UNIQUE (fork_id, task_id)
);

CREATE TABLE iw_result (
  fork_id       VARCHAR(64) NOT NULL,
  seq           BIGINT NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  payload       BLOB NOT NULL,
  created_at    TIMESTAMP NOT NULL,
  PRIMARY KEY (fork_id, seq),
  UNIQUE (fork_id, task_id)
);

CREATE TABLE iw_fork_child (
  parent_id     VARCHAR(64) NOT NULL,
  child_id      VARCHAR(64) NOT NULL,
  PRIMARY KEY (parent_id, child_id)
);

CREATE TABLE iw_dlq (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue         VARCHAR(128) NOT NULL,
  fork_id       VARCHAR(64) NOT NULL,
  task_id       VARCHAR(64) NOT NULL,
  type_id       VARCHAR(128) NOT NULL,
  payload       BLOB NOT NULL,
  attempt       INT NOT NULL,
  error_code    VARCHAR(64),
  error_message VARCHAR(1024),
  created_at    TIMESTAMP NOT NULL
);
```

索引：

```sql
CREATE INDEX ix_task_claim ON iw_task (queue, state, visible_at, id);
CREATE INDEX ix_task_lease ON iw_task (state, locked_until);
CREATE INDEX ix_task_fork  ON iw_task (fork_id, state);
CREATE INDEX ix_fork_expire ON iw_fork (expires_at);
```

> broker 和 ledger 使用同一张 `iw_task`：`state` 同时承担投递状态和任务状态，
> 避免两份状态不一致。payload 在完成且 fork retention 到期后随 task 行清理。

## 4. 状态映射

| v2 概念 | DB 列 |
|---|---|
| task 待执行 | `state=READY` 且 `visible_at <= now()` |
| 在途 / 租约 | `state=RUNNING` + `locked_by/locked_until` |
| 成功 | `state=SUCCEEDED` |
| 可重试 | `state=READY`、`attempt+1`、`visible_at=now()+backoff` |
| 不可重试 | `state=FAILED` |
| 死信 | `state=DEAD_LETTERED` + `iw_dlq` 行 |
| 取消 | `state=CANCELLED` |
| fork settle | `iw_fork.state=DONE` 且 `pending=0` |

`attempt` 语义与 v2 一致：每次 claim/reclaim 递增，`onSucceed/onFail` 用
`WHERE attempt = ?` 做 fencing。

## 5. 领取（claim）

PostgreSQL（9.5+）：

```sql
UPDATE iw_task
SET state = 'RUNNING',
    locked_by = :owner,
    locked_until = now() + (:visibilityTimeout * interval '1 second'),
    attempt = attempt + 1,
    delivery_count = delivery_count + 1
WHERE id = (
  SELECT id FROM iw_task
  WHERE queue = :queue
    AND state = 'READY'
    AND visible_at <= now()
  ORDER BY visible_at, id
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
RETURNING id, fork_id, task_id, type_id, payload, attempt;
```

- `SKIP LOCKED` 让多个 worker 并发 claim 不互相阻塞；
- `ORDER BY visible_at, id` 是近似 FIFO，不保证严格公平；
- 使用 **数据库时间** `now()`，不依赖节点时钟；
- 批量 claim 可用 `LIMIT n`，但要注意事务持有时间。

MySQL 8.0+ 同样支持 `SKIP LOCKED`；SQL Server 用 `READPAST`；Oracle 用
`SKIP LOCKED`。

## 6. 续租、回收、ack

**续租**

```sql
UPDATE iw_task
SET locked_until = now() + (:visibilityTimeout * interval '1 second')
WHERE id = :id AND locked_by = :owner AND state = 'RUNNING';
```

**回收**（任一节点周期执行，`SKIP LOCKED` 避免重复）：

```sql
UPDATE iw_task
SET state = CASE WHEN delivery_count >= :maxDeliveries
                 THEN 'DEAD_LETTERED' ELSE 'READY' END,
    locked_by = NULL,
    locked_until = NULL,
    visible_at = now()
WHERE id IN (
  SELECT id FROM iw_task
  WHERE state = 'RUNNING' AND locked_until < now()
  ORDER BY locked_until
  LIMIT :batch
  FOR UPDATE SKIP LOCKED
)
RETURNING id, fork_id, task_id, attempt, delivery_count, payload;
```

- 回收和完成并发时，行锁决定先后；完成用 `attempt` fencing，旧 attempt 的结果被忽略；
- 超过 `maxDeliveries` 的行也要更新 fork `pending--`、写 DLQ（放在同一事务）。

**ack**

- DB 版的 `ack` 可以是 no-op（完成/失败事务已经把行置终态），或更新 `acked_at`；
- 不要用 `DELETE` 作为 ack：join/fencing 需要保留 task 状态到 retention。

## 7. 完成、重试、失败

这些都由 `StandardForkLedger` 生成 plan，`JdbcTaskBackendOps.apply` 在一个事务中执行。

**完成**：

```sql
BEGIN;
UPDATE iw_task
SET state='SUCCEEDED', finished_at=now(), error_code=NULL
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';

INSERT INTO iw_result(fork_id, seq, task_id, payload, created_at)
VALUES (:fork, :seq, :task, :result, now())
ON CONFLICT (fork_id, task_id) DO NOTHING;

UPDATE iw_fork
SET succeeded = succeeded + 1, pending = pending - 1
WHERE fork_id=:fork;

UPDATE iw_fork
SET state='DONE', settled_at=now()
WHERE fork_id=:fork AND state='SEALED' AND pending=0;

UPDATE iw_fork SET version = version + 1
WHERE fork_id=:fork AND version=:expectedVersion;
COMMIT;
```

- `UPDATE ... WHERE attempt=...` 返回 0 行表示 stale/重复，直接提交（幂等）；
- `INSERT ... ON CONFLICT` 保证同一 task 只写一条结果；
- fork settle 与计数在同一事务，天然原子。

**重试**：

```sql
UPDATE iw_task
SET state='READY', attempt=attempt+1,
    visible_at=now() + (:backoff * interval '1 second'),
    locked_by=NULL, locked_until=NULL,
    error_code=:code, error_message=:msg
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';
```

- 不需要单独的延迟表：`visible_at` 就是延迟队列；
- 不需要 `scheduler.schedule` 再写一次；retry plan 已经包含 `visibleAt`。

**失败 / 死信**：

```sql
UPDATE iw_task SET state='FAILED'|'DEAD_LETTERED', finished_at=now() ...
WHERE fork_id=:fork AND task_id=:task AND attempt=:attempt AND state='RUNNING';

INSERT INTO iw_dlq(...) VALUES (...);

UPDATE iw_fork SET failed=failed+1, pending=pending-1 WHERE fork_id=:fork;
UPDATE iw_fork SET state='DONE', settled_at=now()
WHERE fork_id=:fork AND state='SEALED' AND pending=0;
```

## 8. 取消与 link

**取消 fork**：

- 一个事务更新 `iw_fork.state='CANCELLED'`；
- 递归标记 children（PostgreSQL 可用递归 CTE，其他方言用应用层循环，限制深度）；
- 未开始的 task 在 claim 后由 `onStart` 检查 fork 状态并置 `CANCELLED`；
- 运行中的 task 只能 best-effort：应用层中断，迟到结果被 fencing 忽略。

**link**：

```sql
BEGIN;
INSERT INTO iw_fork_child(parent_id, child_id) VALUES (:parent, :child);
UPDATE iw_fork SET pending = pending + 1, links = links + 1
WHERE fork_id=:parent;
UPDATE iw_fork SET parent_id=:parent WHERE fork_id=:child;
COMMIT;
```

子 fork settle 时在同一事务里对父 `pending--`，并继续向上传播（限制深度）。
注意锁顺序：按 `fork_id` 排序或先父后子，避免死锁。

## 9. join 与信号

- `SignalBus` 默认 **no-op**，`join` 用轮询 `SELECT state,pending,... FROM iw_fork`；
  轮询间隔 `joinPollInterval`（默认 1–2s）；
- PostgreSQL 可选 `LISTEN/NOTIFY` 作为加速：settle 时 `NOTIFY`，等待者收到后读快照；
  仍保留轮询兜底（NOTIFY 不持久）；
- join 先读快照，再订阅，再读快照，避免丢唤醒；
- 结果按 `seq` 排序读取 `iw_result`；
- retention 到期后 join 返回 `EXPIRED`。

## 10. 幂等、fencing 与一致性

| 不变量 | DB 保证 |
|---|---|
| 提交：pending++ 与插入 task 原子 | 同一事务 |
| 完成：终态 + 结果 + 计数原子 | 同一事务 |
| 每个 task/attempt 只记一次终态 | `WHERE attempt=? AND state='RUNNING'` + 行锁 |
| 结果不重复 | `UNIQUE(fork_id, task_id)` |
| ack 前终态已存在 | 完成事务提交后才返回 |
| attempt fencing | `attempt` 条件更新 |
| 取消与成功竞态 | 行锁 + first-writer-wins |
| plan 并发 | 结构类 `iw_fork.version` 乐观锁冲突由 core 重算；完成类免版本比对（行锁+计数增量+attempt 条件更新） |

数据库的隔离级别建议 `READ COMMITTED`；不要用 `SERIALIZABLE` 作为默认，
否则要处理重试。handler 执行期间**不要持有数据库事务**：claim/apply 都应是短事务。

## 11. 清理、索引与分区

- task 行保留到 fork retention 到期：用于 fencing、join 和审计；
- `iw_result` 与 `iw_task` 按 `expires_at` 定期删除或分区 drop；
- `iw_dlq` 设置保留时间和告警；
- 大表按 `queue` 或时间分区；`ix_task_claim` 是关键索引；
- `iw_fork.pending` 是热点行：大 fork（10 万+）会有行锁竞争。缓解：
  - 分 chunk fork；
  - 批量完成更新；
  - 或把计数拆成多个 shard 行，join 时汇总（复杂度换吞吐）。

## 12. 性能与适用场景

| 维度 | DB 版 | Redis 版 |
|---|---|---|
| 延迟 | 毫秒~几十毫秒（受 DB 影响） | 亚毫秒~毫秒 |
| 吞吐 | 中低（受行锁/索引/事务影响） | 高 |
| 一致性 | 强（本地事务） | 依赖 Lua + 单 slot |
| 运维 | 复用现有 DB、备份/审计方便 | 需要 Redis HA/AOF |
| 大 fork 计数 | 热点行竞争 | 单 key 自增也热，但更快 |
| 延迟重试 | `visible_at`，简单 | ZSET + Lua |
| join 唤醒 | 轮询 / LISTEN-NOTIFY | pub/sub + 轮询 |

适合：吞吐要求不高、已有强一致数据库、希望复用备份/审计/事务能力的场景。
不适合：极高吞吐、大量短任务、超大 fork。

## 13. 方言与测试

- PostgreSQL：`SKIP LOCKED`、`RETURNING`、`ON CONFLICT`、递归 CTE、`LISTEN/NOTIFY`；
- MySQL 8+：`SKIP LOCKED`、`ON DUPLICATE KEY`，无 `RETURNING`（用 `SELECT` 补）；
- SQL Server：`READPAST` + `OUTPUT`；
- Oracle：`SKIP LOCKED` + `RETURNING INTO`；
- 测试用 Testcontainers 跑真实数据库，接入 `task-engine-conformance`；
- 必测：并发 claim、租约回收、完成与回收竞态、重试、死信、取消、link、retention、
  事务回滚、连接池耗尽、时钟使用 DB 时间、`apply` 版本冲突。

## 14. 待决

- `TaskBackendOps.snapshot/apply` 作为唯一原子边界（已关闭）；
- DB 版交付节奏：下一版；
- schema 迁移工具（Flyway/Liquibase）与表名前缀/多租户策略；
- 大 fork 计数热点是否接受，还是首版就做 shard/批量；
- PostgreSQL `LISTEN/NOTIFY` 是否作为可选加速，还是统一轮询。
