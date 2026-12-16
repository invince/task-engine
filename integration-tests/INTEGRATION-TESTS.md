# K8s real-cluster integration test inventory

> Cases verified against a real cluster (k3d/k3s) in the `integration-tests` module.
> Test code lives in `integration-tests/src/test/java/io/github/invince/taskengine/integration/k8s/`,
> not in the conformance module (registered in
> `../../conformance/conformance-tests.md` §6 R8/R9). K8s cases are gated by
> `TASKENGINE_K8S_SMOKE=true`, the Redis+K8s end-to-end case additionally by
> `TASKENGINE_K8S_E2E=true`; all skipped by default `mvn test`.

## Running

```bash
k3d cluster create smoke --wait --timeout 120s
k3d kubeconfig get smoke > /tmp/kubeconfig
# End-to-end also needs the pod-worker image imported first (see E1 below)
mvn -B -q package -pl integration-tests -am -DskipTests
docker build -f integration-tests/Dockerfile.pod-worker -t taskengine/pod-worker:e2e integration-tests
k3d image import taskengine/pod-worker:e2e -c smoke
TASKENGINE_K8S_SMOKE=true TASKENGINE_K8S_E2E=true KUBECONFIG=/tmp/kubeconfig \
  mvn -B test -pl integration-tests -am \
  -Dtest='K8sRealCluster*,RedisK8sIntegrationTest' \
  -Dsurefire.failIfNoSpecifiedTests=false
```

Manual workflow: `.github/workflows/k8s-integration.yml` (`workflow_dispatch`).
Intentionally not part of regular CI (`ci.yml` does not call it); trigger
manually or run locally as above. The 12-case version measured ~65s in CI
(run 49257939281); the 16-case suite takes ~50s locally (excluding cluster creation).

## Tested cases (32)

`K8sRealClusterSmokeTest` (1)

| # | Method | Verifies |
|---|---|---|
| S1 | `spawnListStopAgainstRealCluster` | Baseline: spawn → visible in list/stats → ABORT stop → gone (pod execution not required) |

`K8sRealClusterIntegrationTest` (24)

| # | Method | Verifies |
|---|---|---|
| K1 | `spawnSpecAcceptedByApiServerWithLabelsEnvAndKindSemantics` | API server accepts the Job; labels (sanitized queue, kind, managed-by, spec labels), env (TASKENGINE_QUEUE/KIND/WORKER_ID, config/spec env, image/command not leaked), image override, PERMANENT's OnFailure/backoffLimit=6/parallelism/completions/TTL/grace |
| K2 | `oneshotSpecIsNeverRestart` | ONESHOT: backoffLimit=0, restartPolicy=Never, iw2-kind=oneshot |
| K3 | `spawnIsIdempotentSequentiallyAndConcurrently` | Same idempotency key: sequential and 8-thread concurrent spawn create exactly one Job (getJob short-circuit + 409 path) |
| K4 | `listFiltersByQueueAndKindOnRealLabelSelectors` | Real label selectors filter by sanitized queue / kind correctly |
| K5 | `permanentPodActuallyRunsAndStatsReflectIt` | Pod reaches Running; stats actual/running/desired correct; `WorkerInfo.state=RUNNING` |
| K6 | `oneshotCompletingJobMapsToStopped` | busybox `true` completion → `STOPPED` |
| K7 | `oneshotFailingJobMapsToLost` | busybox `false` failure → `LOST` |
| K8 | `gracefulStopRemovesJobFromCluster` | Job gone from the cluster after GRACEFUL stop |
| K9 | `customTemplateFromConfigMapIsAppliedAndOurEnvWins` | Template read from a real ConfigMap (labels/annotations, sidecar container, template env defaults honored, our TASKENGINE_QUEUE overrides the template's) |
| K10 | `workersAreInvisibleAcrossNamespaces` | Namespace isolation: list/stats/get in another namespace see nothing |
| K11 | `longIdempotencyKeyIsTruncatedAndAccepted` | 200-char idempotency key truncated to ≤63 and accepted by the API server |
| K12 | `abortStopTerminatesTrapExitingPodWellBeforeGrace` | After ABORT stop, a pod whose worker exits on its SIGTERM trap terminates well before the 60s grace expires |
| K13 | `gracefulStopOfTermIgnoringPodWaitsGraceThenKills` | A pod ignoring SIGTERM survives until the 8s grace expires, then is SIGKILLed |
| K14 | `permanentPodRestartsOnFailureUntilStableAttempt` | OnFailure in-place restart (container fs survives restarts), third attempt stabilizes, restartCount ≥2 |
| K15 | `imagePullFailureKeepsWorkerStarting` | Nonexistent image tag → pod in ImagePullBackOff/ErrImagePull; worker stays non-terminal |
| K16 | `abortKillsTermIgnoringPodImmediatelyDespiteLongGrace` | ABORT contract: a TERM-ignoring pod with grace=60 is SIGKILLed immediately (grace-0 pod deletion) and its Job disappears (contrast K13 GRACEFUL waiting out grace) |
| K17 | `sameIdempotencyKeyDifferentQueuesGetDistinctJobs` | Cross-queue idempotency-key collision fixed: distinct Jobs per queue (deterministic disambiguated name); stopping one leaves the other |
| K18 | `ttlGarbageCollectsFinishedJob` | ttl=1s: the API server's TTL controller really garbage-collects the finished Job |
| K19 | `customTemplateResourcesAndServiceAccountReachThePod` | Template resources/serviceAccount take effect on the real Pod spec (not just Job spec level) |
| K20 | `stopNonexistentIsNoopAndSpawnIntoMissingNamespaceFails` | Stopping a nonexistent Job does not throw; spawning into a missing namespace fails fast with the API error |
| K21 | `scaleSpawnManyDistinctKeysConcurrently` | 30 distinct idempotency keys spawned concurrently all land and list |
| K22 | `permanentBackoffExhaustionMapsToLost` | PERMANENT with backoffLimit=1 repeatedly failing → WorkerInfo=LOST |
| K23 | `customTemplateVolumesMountAndShareBetweenInitAndWorker` | Template emptyDir really mounts: init container writes a marker, worker reads it at the same mount path (log evidence); volumes/initContainers present in the Pod spec |
| K24 | `rbacDeniedSpawnPropagates403` | Empty-Role ServiceAccount token: Job list and spawn both propagate as 403 KubernetesClientException (list first proves the credential really is restricted) |

`RedisK8sIntegrationTest` (7, end-to-end, gated by `TASKENGINE_K8S_E2E=true`)

| # | Method | Verifies |
|---|---|---|
| E1 | `tasksExecuteInPodsAndResultsFlowBackThroughRedis` | Full path: in-cluster Redis (Deployment+Service) → submit-side engine writes tasks → K8s backend spawns Pods (`PodWorkerMain`, image `taskengine/pod-worker:e2e`) → pods claim/execute from Redis → results flow back through Redis to join; worker Jobs are deleted after engine close. The test JVM reaches Redis via port-forward |
| E2 | `killedPodTaskIsReclaimedAndCompletedByReplacement` | Pod deleted mid-execution → lease expiry → replacement pod reclaims and completes exactly once (pod-side visibility set to 5s via env). Exposed+fixed a real bug: a Job briefly reads LOST while its pod is deleted, the reconciler drops its slot, and close() then never deletes the leaked Job (`WorkerSupervisor.stopAll` now also sweeps backend-truth listings) |
| E3 | `slowTasksCompleteAcrossMultiplePods` | Scale/spread: 12 slow (3s) tasks all complete with the correct result set, and pod logs prove ≥2 distinct pods executed work |
| E4 | `oneshotWorkersExecuteTasks` | ONESHOT shape (LAZY + `requestWorker(ONESHOT)`): tasks execute in pods; the pod program reads `TASKENGINE_KIND=ONESHOT` and exits naturally when idle so the Job reaches succeeded≥1 (asserted before submit-side close) |
| E5 | `unpullableWorkerImageLeavesJoinIncomplete` | Worker image does not exist → assert a pod really reaches ImagePullBackOff/ErrImagePull, then join is TIMED_OUT with no results |
| E6 | `gracefulStopDrainsInFlightTaskInPod` | Graceful-drain contract: on GRACEFUL stop the pod pauses claiming, waits for the in-flight handler (6s) to finish and settle within grace, then exits (drain wait runs in the shutdown-hook thread; returning from the hook would halt the JVM first). ABORT/SIGKILL skip this path |
| E7 | `podWorkerReconnectsAfterRedisPodKilledAndReplaced` | Online Redis replacement: delete the Redis pod (Deployment replaces it behind the same Service, fresh data set) → submit-side port-forward is rebound on the same local port → a pre-kill worker pod (same name+UID, never restarted) reconnects through the Service and executes again. Exposed+fixed a real bug: `tryClaimLaneOnce` did not handle NOGROUP, so after a Redis replacement the cached group-ensured flag made XREADGROUP fail forever (`RedisTaskBackendOps` now evicts the cached flag on NOGROUP, mirroring the reclaim path) |

## Bug found by these tests

- `sanitizeLabelValue` turned queue `orders!` into `orders-` (a trailing `-`
  is not a valid label value); the real API server returns 422, invisible to
  fake unit tests. Fixed: strip non-alphanumeric edges after sanitizing,
  empty result falls back to `unknown`
  (`worker-k8s/.../K8sWorkerBackendOps.java`).

## Known pitfalls

- Smoke and integration tests must use **different namespaces**: the smoke
  test deletes its namespace in a finally block, and a Terminating namespace
  rejects new content. Integration defaults to `taskengine-smoke-it` and
  waits for Active.
- Re-running on the same cluster can hit the previous run's Terminating
  window; wait for deletion or use a fresh cluster (CI always does).

## Not yet covered

- Deleting a nonexistent Job, error propagation under RBAC denial
- Scale behavior under many distinct idempotency keys spawned concurrently
