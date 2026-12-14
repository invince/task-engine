# K8s real-cluster integration test inventory

> Cases verified against a real cluster (k3d/k3s) for the `worker-k8s` module.
> Test code lives in `worker/worker-k8s/src/test/java/io/github/invince/taskengine/worker/k8s/`,
> not in the conformance module (registered in
> `../../conformance/14-integration-tests.md` §6 R8/R9). All cases are gated by
> `TASKENGINE_K8S_SMOKE=true` and skipped by default `mvn test`.

## Running

```bash
k3d cluster create smoke --wait --timeout 120s
k3d kubeconfig get smoke > /tmp/kubeconfig
TASKENGINE_K8S_SMOKE=true KUBECONFIG=/tmp/kubeconfig \
  mvn -B test -pl worker/worker-k8s -am \
  -Dtest='io.github.invince.taskengine.worker.k8s.K8sRealCluster*,io.github.invince.taskengine.worker.k8s.*IntegrationTest' \
  -Dsurefire.failIfNoSpecifiedTests=false
```

Manual workflow: `.github/workflows/k8s-integration.yml` (`workflow_dispatch`).
Intentionally not part of regular CI (`ci.yml` does not call it); trigger
manually or run locally as above. The 12-case version measured ~65s in CI
(run 49257939281); the 16-case suite takes ~50s locally (excluding cluster creation).

## Tested cases (16)

`K8sRealClusterSmokeTest` (1)

| # | Method | Verifies |
|---|---|---|
| S1 | `spawnListStopAgainstRealCluster` | Baseline: spawn → visible in list/stats → ABORT stop → gone (pod execution not required) |

`K8sRealClusterIntegrationTest` (15)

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

- State after PERMANENT backoffLimit exhaustion (OnFailure + CrashLoopBackOff
  backoff is too slow to test routinely)
- Custom-template resources/volumes/serviceAccount taking effect on the pod
- TTL-based garbage collection after Job completion
- Deleting a nonexistent Job, error propagation under RBAC denial
- Scale behavior under many distinct idempotency keys spawned concurrently
