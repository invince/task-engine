# K8s 真集群集成测试清单

> 记录 `integration-tests` 模块在真实集群（k3d/k3s）上已测的 case。测试代码在
> `integration-tests/src/test/java/io/github/invince/taskengine/integration/k8s/`，
> 不在 conformance 模块（登记于 `../../conformance/conformance-tests.cn.md` §6 R8/R9）。
> K8s 用例由 `TASKENGINE_K8S_SMOKE=true` 门控，Redis+K8s 端到端另需 `TASKENGINE_K8S_E2E=true`；默认 `mvn test` 全跳过。

## 运行方式

```bash
# 本地：装 k3d 后建集群，kubeconfig 指过去即可（不依赖 GitHub）
k3d cluster create smoke --wait --timeout 120s
k3d kubeconfig get smoke > /tmp/kubeconfig
# 端到端另需先构建 Pod worker 镜像并导入集群（见下文 E1）
mvn -B -q package -pl integration-tests -am -DskipTests
docker build -f integration-tests/Dockerfile.pod-worker -t taskengine/pod-worker:e2e integration-tests
k3d image import taskengine/pod-worker:e2e -c smoke
TASKENGINE_K8S_SMOKE=true TASKENGINE_K8S_E2E=true KUBECONFIG=/tmp/kubeconfig \
  mvn -B test -pl integration-tests -am \
  -Dtest='K8sRealCluster*,RedisK8sIntegrationTest' \
  -Dsurefire.failIfNoSpecifiedTests=false
```

手动 workflow：`.github/workflows/k8s-integration.yml`（`workflow_dispatch`）。
刻意不进常规 CI（`ci.yml` 不调用），需要时手动触发或本地按上文跑。
12-case 版本曾在 CI 实测约 65s（run 49257939281）；16-case 版本本地全套约 50s（不含建集群）。

## 已测 case（32）

`K8sRealClusterSmokeTest`（1）

| # | 方法 | 验证点 |
|---|---|---|
| S1 | `spawnListStopAgainstRealCluster` | 基本链路：spawn → list/stats 可见 → ABORT stop → 消失（不要求 Pod 真跑） |

`K8sRealClusterIntegrationTest`（24）

| # | 方法 | 验证点 |
|---|---|---|
| K1 | `spawnSpecAcceptedByApiServerWithLabelsEnvAndKindSemantics` | API server 接受 Job；label（queue 消毒、kind、managed-by、spec label）、env（TASKENGINE_QUEUE/KIND/WORKER_ID、config/spec env，image/command 不泄漏）、image override、PERMANENT 的 OnFailure/backoffLimit=6/parallelism/completions/TTL/grace |
| K2 | `oneshotSpecIsNeverRestart` | ONESHOT：backoffLimit=0、restartPolicy=Never、iw2-kind=oneshot |
| K3 | `spawnIsIdempotentSequentiallyAndConcurrently` | 同一幂等键顺序重复 spawn 与 8 线程并发 spawn 均恰好一个 Job（getJob 短路 + 409 路径） |
| K4 | `listFiltersByQueueAndKindOnRealLabelSelectors` | 真实 label selector 按 queue（消毒后）/kind 过滤正确 |
| K5 | `permanentPodActuallyRunsAndStatsReflectIt` | Pod 真到 Running；`stats` actual/running/desired 计数正确；`WorkerInfo.state=RUNNING` |
| K6 | `oneshotCompletingJobMapsToStopped` | busybox `true` 跑完 → `STOPPED` |
| K7 | `oneshotFailingJobMapsToLost` | busybox `false` 失败 → `LOST` |
| K8 | `gracefulStopRemovesJobFromCluster` | GRACEFUL stop 后 Job 从集群消失 |
| K9 | `customTemplateFromConfigMapIsAppliedAndOurEnvWins` | 真 ConfigMap 读模板（label/annotation、sidecar 容器、模板 env 默认值生效，我方 TASKENGINE_QUEUE 覆盖模板值） |
| K10 | `workersAreInvisibleAcrossNamespaces` | namespace 隔离：另一 ns 的 list/stats/get 均不可见 |
| K11 | `longIdempotencyKeyIsTruncatedAndAccepted` | 200 字符幂等键截断到 ≤63 且被 API 接受 |
| K12 | `abortStopTerminatesTrapExitingPodWellBeforeGrace` | ABORT stop 后 trap 响应 SIGTERM 的 Pod 在 grace（60s）耗尽前即终止 |
| K13 | `gracefulStopOfTermIgnoringPodWaitsGraceThenKills` | 忽略 SIGTERM 的 Pod 活过 grace（8s）才被 SIGKILL |
| K14 | `permanentPodRestartsOnFailureUntilStableAttempt` | OnFailure 原地重启（容器 fs 计数器跨重启保留），第 3 次尝试稳定，restartCount ≥2 |
| K15 | `imagePullFailureKeepsWorkerStarting` | 不存在镜像 tag → Pod 进入 ImagePullBackOff/ErrImagePull；worker 保持非终态 |
| K16 | `abortKillsTermIgnoringPodImmediatelyDespiteLongGrace` | ABORT 契约：忽略 TERM 的 Pod 在 grace=60 时仍被立即 SIGKILL（grace-0 删 Pod），Job 随之消失（对照 K13 GRACEFUL 等 grace 耗尽） |
| K17 | `sameIdempotencyKeyDifferentQueuesGetDistinctJobs` | 同幂等键跨队列碰撞已修复：两队列各得独立 Job（确定性消歧名），停一个不影响另一个 |
| K18 | `ttlGarbageCollectsFinishedJob` | ttl=1s：Job 成功后被 API server 的 TTL controller 真回收 |
| K19 | `customTemplateResourcesAndServiceAccountReachThePod` | 模板 resources/serviceAccount 在真 Pod spec 上生效（不止 Job spec 层） |
| K20 | `stopNonexistentIsNoopAndSpawnIntoMissingNamespaceFails` | stop 不存在的 Job 不抛；向不存在的 namespace spawn 快速失败（API 错误上抛） |
| K21 | `scaleSpawnManyDistinctKeysConcurrently` | 30 个不同幂等键并发 spawn 全部落库可列 |
| K22 | `permanentBackoffExhaustionMapsToLost` | PERMANENT + backoffLimit=1 持续失败 → WorkerInfo=LOST |
| K23 | `customTemplateVolumesMountAndShareBetweenInitAndWorker` | 模板 emptyDir 真挂载：initContainer 写入 marker、worker 在同一挂载点读到（日志证据），Pod spec 中 volumes/initContainers 齐备 |
| K24 | `rbacDeniedSpawnPropagates403` | 空 Role 的 ServiceAccount token：list Jobs 与 spawn 均以 403 KubernetesClientException 上抛（先用 list 证明凭据确实受限） |

`RedisK8sIntegrationTest`（7，端到端，`TASKENGINE_K8S_E2E=true` 门控）

| # | 方法 | 验证点 |
|---|---|---|
| E1 | `tasksExecuteInPodsAndResultsFlowBackThroughRedis` | 全链路：集群内 Redis（Deployment+Service）→ 提交方 engine 写任务 → K8s backend 拉起 Pod（`PodWorkerMain`，镜像 `taskengine/pod-worker:e2e`）→ Pod 内认领执行 → 结果经 Redis 回写 join；engine close 后 worker Job 被删除。测试 JVM 经 port-forward 连 Redis |
| E2 | `killedPodTaskIsReclaimedAndCompletedByReplacement` | 执行中删 Pod → 租约过期 → 替代 Pod 认领并完成恰一次（Pod 侧 visibility 由 env 配 5s）。过程中发现并修复真 bug：Job 在 Pod 删除瞬间短暂读 LOST，reconciler 摘掉 slot 后其 Job 永不被 close 清理（`WorkerSupervisor.stopAll` 已改为扫 backend 真相列表一并删除） |
| E3 | `fiftyTasksCompleteAcrossPods` | 规模：50 任务全部完成、结果集合正确 |
| E4 | `oneshotWorkersExecuteTasks` | ONESHOT 形态（LAZY + `requestWorker(ONESHOT)`）：任务在 Pod 内执行完成；Pod 程序读 `TASKENGINE_KIND=ONESHOT`，空闲后自然退出使 Job succeeded≥1（在提交端 close 前断言） |
| E5 | `unpullableWorkerImageLeavesJoinIncomplete` | worker 镜像不存在 → 先断言 Pod 真进入 ImagePullBackOff/ErrImagePull，再断言 join 为 TIMED_OUT 且无结果 |
| E6 | `gracefulStopDrainsInFlightTaskInPod` | 优雅排空契约：GRACEFUL stop 时 Pod 先暂停认领、等在途 handler（6s）在 grace 内完成并结算、再退出（排空在 shutdown hook 线程中等待，return 即退出不排空）。ABORT/SIGKILL 不走此路径 |
| E7 | `podWorkerReconnectsAfterRedisPodKilledAndReplaced` | 在线替换 Redis：删 Redis Pod（Deployment 在同一 Service 后补位新 Pod、全新数据集）→ 提交侧 port-forward 在同本地端口重绑 → 杀前某 worker Pod（同名同 UID、从未重启）经 Service 重连并再次执行。揪出并修复了一个真 bug：`tryClaimLaneOnce` 不处理 NOGROUP，Redis 被替换后已缓存的 group-ensured 标记让 XREADGROUP 永远失败（现收到 NOGROUP 时与 reclaim 路径一致，驱逐该标记） |

## 测试中发现并修复的 bug

- `sanitizeLabelValue` 把队列名 `orders!` 消毒成 `orders-`（尾部 `-` 不是合法
  label 值），真集群返回 422，假单测看不出来。已修：消毒后剥首尾非字母数字，
  空结果兜底 `unknown`（`worker-k8s/.../K8sWorkerBackendOps.java`）。

## 已知坑

- smoke 与 integration 测试必须用**不同 namespace**：smoke 在 finally 删自己的
  namespace，Terminating 状态会拒绝新建内容。integration 默认用
  `taskengine-smoke-it` 并等待 Active。
- 同一集群重复跑：上一轮的 namespace 还在 Terminating 窗口时会失败，等删除
  完成或换集群（CI 每次新集群，无此问题）。

## 未覆盖（待补）

