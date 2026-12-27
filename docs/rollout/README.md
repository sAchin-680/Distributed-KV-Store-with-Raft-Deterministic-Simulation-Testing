# Rolling upgrade under load

Every node in a five-node cluster was replaced while eight clients drove reads, writes and deletes against it without pausing. The question is what the clients saw.

Reproduce with `make rollout` against a running cluster, or `./deploy/rollout.sh run`.

## Result

Seven of the nine rollouts recorded here passed. The other two exposed a bug in the client and one in the checker, both described below. In every one all five pods were replaced — the pod UIDs before and after differ.

The current code, 27 December 2026:

| Run | Workload | Operations | Outcome unknown | Pods replaced in | Linearizable |
| --- | --- | --- | --- | --- | --- |
| [`131247`](rollout-20261227-131247.log) | 2m30s | 171,062 | **16 (0.0094%)** | 148s | yes, checked in 455ms |
| [`131552`](rollout-20261227-131552.log) | 2m30s | 174,996 | **24 (0.0137%)** | 163s | yes, checked in 370ms |
| [`131854`](rollout-20261227-131854.log) | 2m30s | 175,588 | **48 (0.0273%)** | 160s | yes, checked in 344ms |

Earlier the same day, before the two fixes:

| Run | Successful operations until | Operations | Outcome unknown | Pods replaced in | Linearizable |
| --- | --- | --- | --- | --- | --- |
| [`124453`](rollout-20261227-124453.log) | 2m30s | 178,050 | 16 (0.0090%) | 145s | yes, checked in 362ms |
| [`125301`](rollout-20261227-125301.log) | **1m47s** of 2m30s | 128,721 | 88 | 160s | **reported as not linearizable** |
| [`130108`](rollout-20261227-130108.log) | **1m47s** of 2m30s | 127,223 | 88 | 161s | **no verdict**, the checker ran out of memory |

20 September 2026:

| Run | Workload | Operations | Outcome unknown | Pods replaced in | Linearizable |
| --- | --- | --- | --- | --- | --- |
| [`113934`](rollout-20260920-113934.log) | 2m00s | 138,129 | 16 (0.0116%) | 161s | yes, checked in 156ms |
| [`120332`](rollout-20260920-120332.log) | 2m30s | 140,071 | 16 (0.0114%) | 160s | yes, checked in 342ms |
| [`164438`](rollout-20260920-164438.log) | 2m30s | 132,409 | 40 (0.0302%) | 134s | yes, checked in 405ms |

Eight clients over five keys in every run.

## The two that failed

Neither run kept its history, so the rollout was repeated with the history and every pod's log saved. It failed the same way, and showed two separate faults.

**The client stalled.** The last leader change came as the fourth pod was replaced. The cluster had a new leader 1.2 seconds later, but every operation from all eight clients timed out from then until the run ended, 45 seconds on. A replaced pod's old address answers nothing at all, so a connection to it neither succeeds nor fails, and gRPC allows 20 seconds before giving up. An operation is allowed five. Each one spent all of it on the dead address, and the next began in the same place. The client now gives a connection half a second and moves on. The code had been like that from the start; earlier rollouts passed because it depends on which pod is leading as the last ones are replaced.

**The checker then misjudged what was left.** With every operation lost at the end, some keys finished with reads that never got an answer. The checker treated those as having answered "not found", which contradicted the value the key held. The store had done nothing wrong: the fixed checker decides the repeated run's history in 130 ms and finds it linearizable, where the old one reported a violation. The [chaos runs](../chaos-runs/) have the details, including the run this same bug had left undecided.

The verdict on `125301` itself cannot be revisited, because its history is gone. It ended in the same stall, with the same kind of history.

## The unknown outcomes

Not zero, and it is worth being exact about why rather than rounding it away.

An operation is recorded as *unknown* when the client never learned its outcome — the connection went away before an answer came back. It is deliberately not recorded as a failure, because a write whose answer was lost may still have committed. That distinction is the whole reason the checker can be trusted here: it places those operations wherever a valid linearization needs them, including "it took effect", rather than dropping them and checking a history with holes in it.

Sixteen to forty-eight across five pod replacements is roughly three to ten per replacement, and that is the expected shape. When the pod holding leadership is terminated, the operations already in flight on it are exactly what is lost — the client sent them, the leader went away, and no answer is coming. The client retries against the next endpoint and continues; what it cannot do is find out what happened to the request already on the wire.

So the unavailability window is bounded by a single leader election, which is 1–2 seconds by construction (`tick` × `electionTicks`, randomised up to double). At roughly 880–1,170 operations per second, a couple of seconds of election would cost thousands of operations if the cluster genuinely stopped serving. It cost 16 to 48, because it does not stop: the other four nodes keep a majority throughout, a new leader is elected from among them, and only the requests physically in flight on the departing node are lost.

## Why it holds

Three mechanisms, each of which can be removed to break it.

**The StatefulSet replaces one pod at a time, in descending ordinal order, waiting for each to report Ready before touching the next.** Readiness here requires a known leader, so that wait is load-bearing rather than cosmetic — it is what stops the next node going down before the cluster has re-formed around the last one. Four of five nodes are up at every instant, which is a majority.

**Identity survives the restart.** `kv-raftkv-3` is node 4 before and after, with the same disk. It rejoins as the voter the configuration already expects, catches up from the leader, and counts toward quorum again. A returning node that came back as a *new* node would leave the old one permanently unreachable in the configuration, and five such restarts would put the cluster below quorum against members that no longer exist. This is why it is a StatefulSet and not a Deployment — see [ADR-0004](../adr/0004-statefulset-not-deployment.md).

**The client follows the leader.** A write to a follower is refused with a hint naming the leader, and the client library retries there. The workload addresses all five pods individually rather than through the load-balanced Service, so when one refuses, there is somewhere else to go immediately.

The PodDisruptionBudget does not show up in this run, because nothing else was competing for the nodes. It matters when something is: the StatefulSet's one-at-a-time behaviour protects against *itself*, not against a concurrent node drain, and `minAvailable: 3` is what stops an upgrade and a drain together taking the cluster below a majority.

## Reading the report

`rollout-<timestamp>.log` records the pod UIDs before and after. The names are identical on both sides — that is the point of a StatefulSet — so the UID is the evidence that anything was actually replaced.

The workload runs inside the cluster rather than through a port-forward. A port-forward terminates when its target pod does, and the resulting errors would be the harness failing rather than the store, which would make the error rate meaningless.

## What this does not show

The restart replaces each pod with an identical one. That isolates the mechanism being measured: a real version bump also changes the binary, and a failure would then be ambiguous between "rolling is unsafe" and "the new binary is broken". Kubernetes treats the two identically, so this is the honest test of the rollout, and says nothing about compatibility between two different versions of the code.

These are also runs on a local kind cluster with no competing load and no injected faults. The [chaos runs](../chaos-runs/) cover a damaged network; the [simulator](../../sim/) covers the algorithm under interleavings neither of these can reach.
