# Task Engine - 设计草案

[English](README.md)

> 状态：M1–M3 已落地（core/local/Redis/K8s/starter、路由、生命周期、outbox、链式、DLQ 只读 API、Actuator + admin、TCK/混沌/性能基线）；测试清单见 `conformance/conformance-tests.cn.md`。
>
> 目标：以 **fork / join** 为核心理念，设计一个
> **本地实现** 和一个 **分布式实现**，两者共享同一套 API、语义和契约测试。

## 1. 核心理念

本设计只有两件事：

- **fork**：把一批任务投放进共享队列，由 worker 并行处理；
- **join**：按组等待这批任务全部结束，拿到结果或失败。

把这两件事提升为一等抽象：

```
producer                          engine                         worker
   |-- fork(options) -------------->|                               |
   |-- submit(TaskType, input) ---->| envelope --> queue/stream ---->| claim
   |                               |<---- ledger (counts/results) --| execute
   |-- seal() -------------------->|                               |
   |-- join(timeout) ------------->|---- wait for settle --------->|
   |<---- JoinResult<R> -----------|                               |
```

一句话模型：

> **Task 是数据，Handler 是代码，Fork 是 join 边界，Engine 是 broker + worker 预算。**

## 2. 设计动机

成熟的阻塞队列式 worker 模型（共享队列、并行处理、按组等待、重试、取消、虚拟线程、崩溃恢复）容易在落地中把实现细节泄漏进 API，常见问题与对策：

| 痛点 | 根因 | 对策 |
|---|---|---|
| 分布式任务必须整体序列化，无法注入框架 bean | 任务对象 = 执行逻辑 + 数据，一起上线 | 消息只传 `typeId + payload`；handler 在各节点注册 |
| 等待空批次靠轮询猜测"还有没有新任务" | 批次没有"结束"边界 | 显式 `seal()`；`join()` 语义确定 |
| 结果一次性、不可重复读 | future 放在内存 map 里 | Fork ledger 持久化，join 幂等、可多次、可超时后重试 |
| 任务必须手动完成 future，不完成就报错 | 任务控制 future | handler 直接 `return` 结果，抛异常即失败 |
| 监控是全局静态单例 | 监控写进核心 | 每 engine 的 event/metrics，无静态状态 |
| 后端差异渗入核心、两套行为 | 核心与适配器边界不清 | 一个 `TaskBackendOps` SPI + core 的标准四适配器 |
| 崩溃恢复要手动触发 | 租约、pending、ack 没有统一模型 | 租约 + 自动 reclaim + attempt fencing |
| 重试/ack/崩溃窗口语义不清 | 没有统一提交规则 | "先留下持久副本，再 ack"的不变量 |

结论：保留 fork/join 内核，重做边界。

## 3. 设计原则

1. **数据与控制分离**：payload 是数据；handler 是节点上的代码；代码不过网线。
2. **Fork 是唯一 join 边界**：没有隐式 group，没有“猜还有没有新任务”。
3. **显式状态机**：Fork/Task 的每一次转换都幂等、可重放。
4. **at-least-once**：不承诺 exactly-once；handler 必须幂等，attempt 作为 fencing token。
5. **结果存储是显式成本**：`NONE` / `AGGREGATE` / `PER_TASK` 三档。
6. **取消是协作式、best-effort**：它不提供事务回滚。
7. **core API 无框架依赖，但 v2.0 强集成 Spring**：core 接口保持纯 Java（无框架注解），官方装配路径是 Spring Boot starter——handler 由 Spring 容器创建/注入（不再需要任何静态定位 holder）；非 Spring 手动装配能用但不承诺支持。将来抽象 IoC 时只需换装配层。
8. **观测按 engine 隔离**：没有静态单例，支持一个 JVM 多个 engine。
9. **本地实现不是玩具**：它实现与分布式相同的语义，是分布式行为的测试床。
10. **结构化 fork（扩展）**：链接子 fork 的结构化语义为扩展预留，v2.0 不实现；自动续链由可选 pipeline 模块提供，不需要特殊 pool 类型。

## 4. 模块规划（后续实现）

```
task-engine/（parent）
  task-engine-core                    # API + kernel + 双 BackendOps SPI + 标准适配器，纯 Java 21
  task/                               # 任务级后端（与 core 拼成完整可用单元）
    task-engine-task-local            # LocalTaskBackendOps（纯内存，无额外依赖）
    task-engine-task-redis            # Redis Streams + Lua（RedisTaskBackendOps）
  worker/                             # worker 级后端
    task-engine-worker-local          # LocalWorkerBackendOps（线程）
    task-engine-worker-k8s            # K8sWorkerBackendOps（一 worker 一 Job，可选）
  codec/
    task-engine-codec-jackson         # Jackson JSON/CBOR 实现（SPI 在 core）
  task-engine-spring-boot-starter     # 瘦 starter：默认捆绑 core + task-local + worker-local + codec-jackson
  task-engine-admin                   # DLQ 查看/重放/丢弃工具（独立模块）
  task-engine-conformance             # 契约测试套件（TCK，首版收尾阶段：实现→demo→Testcontainers 全绿后建）
  task-engine-pipeline                # 可选：stage 链、原子 continuation（见 docs/12）
  task-engine-demo                    # 下一版：简单 demo + Testcontainers(真 Redis) 集成测试
  docs/
```

拼装原则：`core + 任意一个 task 实现 + 任意一个 worker 实现 + 一个 codec` = 完整引擎；默认套件（starter）即 `core + local-task + local-worker + jackson-codec`，开箱可跑。starter 是**瘦**的：redis/k8s 只在用户显式引入对应模块时生效。

版本管理（定案）：所有依赖与插件版本由 **root parent POM 显式统一管理**（`dependencyManagement` + properties），
不 import 外部 BOM（Spring Boot/Jackson 的 BOM 都不整包引入）——看 root 一处即知每个库的版本，升级可追踪；
代价是升级时各库版本需人工对齐（尤其 Jackson 与 Spring Boot 内置版本要对齐到 root 的同一 property），接受这个维护成本。

依赖方向：

```
examples / spring / redis / local  --->  core
conformance                       --->  core + local + redis
core                              --->  JDK (+ slf4j)
```

`core` 永远不依赖任何适配器。

## 5. API 速览

### 精简版（默认本地套件，一行装配）

```java
TaskType<LoadReq, Loaded> LOAD = TaskType.of(
        "order.load", LoadReq.class, Loaded.class,
        (req, ctx) -> loader.load(req));

EngineConfig config = EngineConfig.builder()
        .queue("orders").role(Role.FULL).concurrency(8).build();

try (TaskEngine engine = LocalTaskEngines.local(config, HandlerRegistry.of(LOAD))) {
    Fork<Loaded> fork = engine.fork(ForkOptions.defaults("batch-42"));
    for (LoadReq req : requests) fork.submit(LOAD, req);
    fork.seal();
    List<Loaded> loaded = fork.join(Duration.ofSeconds(30)).requireAllSucceeded().results();
}
```

`LocalTaskEngines.local` 内部拼 `LocalTaskBackendOps + LocalWorkerBackendOps + LocalCodec`，
什么都不用管直接跑。

### 完整版（显式拼后端：Redis 任务后端 + 指定 worker 后端）

```java
// 后端拼装是显式的：换后端只换这一段，engine 与业务代码完全一致
var backend = new StandardEngineBackendFactory().of(
        new RedisTaskBackendOps(redisClient, codec),   // 分布式任务后端(哨兵连接)
        workerOps);                                    // Local/K8s/NoOp 由装配处决定

// worker 节点
TaskEngine worker = TaskEngines.of(backend, config, HandlerRegistry.of(LOAD), codec);
worker.start();

// producer 节点（不消费）：同一套 submit/seal/join，只换 config.role
TaskEngine producer = TaskEngines.of(backend, producerConfig, HandlerRegistry.of(LOAD), codec);
Fork<Loaded> fork = producer.fork(ForkOptions.defaults("batch-42"));
// ... submit / seal / join 完全一样
```

自动续链走 pipeline 模块（`docs/12`）；结构化链式 fork（`ctx.forkChild` 链接派生）为扩展项，v2.0 不实现，设计存档见 `01` §3.6。

## 6. 文档索引

| 文档 | 内容 |
|---|---|
| [docs/01-core-model.md](docs/01-core-model.cn.md) | fork/join 语义、任务模型、状态机、SPI、运行时、API |
| [docs/02-local-adapter.md](docs/02-local-adapter.cn.md) | 本地实现：`LocalTaskBackendOps`、数据结构、线程模型、语义、限制 |
| [docs/03-distributed-adapter.md](docs/03-distributed-adapter.cn.md) | Redis Streams 实现：`RedisTaskBackendOps` 的 key 布局、Lua `apply`、租约、join、故障恢复 |
| [docs/04-testing-and-operations.md](docs/04-testing-and-operations.cn.md) | 测试策略、混沌测试、可观测性、部署与安全 |
| [docs/08-atomicity-and-invariants.md](docs/08-atomicity-and-invariants.cn.md) | 原子性边界、全局不变量、非原子窗口、待确认缺口 |
| [docs/09-failure-and-compensation.md](docs/09-failure-and-compensation.cn.md) | 失败语义、局部清理、最终失败补偿、取消回滚 |
| [docs/10-lifecycle.md](docs/10-lifecycle.cn.md) | 统一生命周期钩子、执行顺序、监控与完成通知 |
| [docs/11-jdbc-adapter.md](docs/11-jdbc-adapter.cn.md) | 数据库版适配器草案（下一版）：`JdbcTaskBackendOps`、表结构、事务原子性、限制 |
| [docs/12-pipeline-and-chain.md](docs/12-pipeline-and-chain.cn.md) | 可选 pipeline 模块：stage 链、异构/同类型 builder、原子 continuation、跨服务二期 |
| [docs/13-high-concurrency.md](docs/13-high-concurrency.cn.md) | 高并发：单 fork 锁、投影读、version/guard、Redis 负载、chunk 与压测门槛 |
| [docs/14-monitor.md](docs/14-monitor.cn.md) | monitor backend：第三个聚合 BackendOps、事件存储 SPI、内存/JDBC 实现 |
| [conformance/conformance-tests.md](conformance/conformance-tests.cn.md) | 测试清单：已测 feature × 后端 × 用例与待补覆盖 |
| [integration-tests/INTEGRATION-TESTS.cn.md](integration-tests/INTEGRATION-TESTS.cn.md) | 真集群集成用例（K8s + Redis/K8s 端到端，共 32）与未覆盖项 |

## 7. 非目标

- exactly-once、分布式事务；
- 跨队列的强有序与公平调度保证（优先级分道只影响同 queue 内的 claim 顺序）；
- 管理 UI / 控制台（DLQ 首版只读 CLI 与 API）；
- 结构化 link、attach 找回 fork、PER_TASK 的 subscribe 侧（均为扩展项，见 `01` §3.6/§3.2）。

## 8. 后续里程碑

| 阶段 | 产出 |
|---|---|
| M0 | 评审并冻结本设计 |
| M1 | `core` + `local` 实现与单元测试最小闭环 |
| M2 | `redis` 适配器 + K8s worker 后端 + 故障注入/混沌测试 |
| M3 | Spring starter、横切功能（路由/生命周期/outbox/DLQ 只读）、示例 |
| M4 | Testcontainers 集成测试 + conformance 收尾、性能压测、Beta |

### 实现顺序（横向视图）

现有文档按 topic 分层（模块视角）不重排；开工时按下面依赖顺序读与建，先后不可颠倒的在“卡点”列标注：

| 阶段 | 读什么 | 建什么 | 卡点 |
|---|---|---|---|
| 0 脚手架 | 本文件 §4 | Maven 多模块骨架、包名坐标、Java/Spring 基线 | 命名与模块基线已定（见 §4） |
| 1 核心闭环 (M1) | `01` → `02` → `08` → `04` §1 | `core`（API/kernel/标准适配器/投影快照/guard）+ `local`（含 LocalWorker 后端）+ 单元测试 | 接口已冻结于 `01`，按图施工 |
| 2 分布式 (M2) | `03` → `13` §4–§6 → `01` §4.7 | `RedisTaskBackendOps`（Lua/Streams/延迟区/ZSET 提升）+ `K8sWorkerBackendOps` + 指纹 meta（主 producer 写） | guard 策略靠压测验证，接口先行 |
| 3 横切功能 | `10`（生命周期/outbox）、`09`（失败/DLQ）、`01` §3.11（路由） | codec、生命周期钩子、outbox 入队、DLQ 只读 API、RoutedEngine 的 dispatch/call、retire 状态 | 补偿/RoutedFork/JDBC 均已定下一版，不在本阶段 |
| 4 收尾 (M3/M4) | `04` §1.3/§2、`12`（可选） | starter、示例、压测；pipeline 模块按需；demo 验证与 Testcontainers、conformance 按 `04` §1 顺序收尾 | 性能门槛见 `13` §9 |

评审阅读顺序（不写代码时）：本文件 → `01` → `13` → `03` → `02` → `08` → `09`/`10` → `12` → `04` → `11`。
