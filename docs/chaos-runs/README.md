# Chaos runs

Recorded histories from a five-node cluster under real network faults, and the
result of checking each one for linearizability.

Every run: five containers, one process each, with `tc`/`netem` applying 60ms
±40ms delay, 3% loss and 5% reordering to every node, plus three `iptables`
partitions and two `SIGKILL`s on a fixed schedule. Ten concurrent clients over
four keys for 75 seconds.

## Results

| Run | Clients | Keys | Operations | Unknown outcome | Result | Search time |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 10 | 4 | 3,835 | 326 (8.5%) | linearizable — undecided until the checker was fixed, see below | 33 ms |
| 2 | 10 | 4 | 3,471 | 325 (9.4%) | linearizable | 2 ms |
| 3 | 10 | 4 | 3,327 | 309 (9.3%) | linearizable | 3 ms |
| 4 | 5 | 6 | 341 | 116 (34%) | linearizable | under 1 ms |
| 5 | 10 | 4 | 2,945 | 284 (9.6%) | linearizable | 9 ms |
| 6 | 10 | 4 | 3,565 | 279 (7.8%) | linearizable | 2 ms |
| 7 | 10 | 4 | 3,707 | 295 (8.0%) | linearizable | 3 ms |
| 8 | 10 | 4 | 3,728 | 322 (8.6%) | linearizable | 2 ms |
| 9 | 10 | 4 | 3,722 | 295 (7.9%) | linearizable | 2 ms |
| 10 | 10 | 4 | 3,831 | 315 (8.2%) | linearizable | 2 ms |
| 11 | 10 | 4 | 3,900 | 275 (7.1%) | linearizable | 6 ms |

Runs 1 to 5 are from 20 September 2026. Runs 6 to 10 are from 27 December 2026,
the first since check-quorum and the client session fix went in. Run 11, the same
day, adds the client's connection timeout from the [rollouts](../rollout/). Every
search time is from re-checking the saved history with the current checker.

Run 4 was recorded deliberately after run 1 proved undecidable, with fewer
clients spread over more keys so the search would terminate. Its far lower
operation count is an artefact of the machine also running run 1's search at the
time; its very high proportion of unknown outcomes is not, and makes it the
harshest of the four despite being the smallest.

"Unknown outcome" means the client never learned whether the operation took
effect — a timeout, or a leader change mid-write. Those are kept in the history
as invoked-and-never-returned rather than discarded, because the write may have
committed anyway. Dropping them would remove exactly the operations most likely
to be involved in a violation, and could let an illegal history check clean.

Roughly 7 to 9% of operations ending in an unknown outcome is what three partitions
and two kills in 75 seconds should produce. A run with none would mean the
faults were not reaching the cluster.

## Reproducing

```bash
make chaos-up                 # five containers, wait for a leader
make chaos-run                # faults and workload together, then check
make chaos-check HISTORY=docs/chaos-runs/history-....json.gz
make chaos-down               # stop and delete the data
```

The histories here are gzipped; `chaos-check` reads either form.

## The first attempt failed, and the harness was at fault

The first three runs reported **NOT LINEARIZABLE**. The checker was right and
the store was not at fault.

Tracing the violation showed reads returning values that appeared nowhere in
that run's history — values written by a client in the *previous* run. Docker
volumes persist between runs, so each run was reading state an earlier one had
left behind, and a history that contains a read of a value it never shows being
written cannot be linearizable no matter how correct the system is.

Fixed by namespacing each run's keys, so a history is self-contained: every
value it reads is one it can see written.

Worth recording rather than quietly fixing. The premise of these runs is that a
failing check means either a real bug or a recording bug, and chasing down which
is the work. Here it was the recording, and reporting it as a consensus bug
would have been wrong.

## An inconclusive search is not a pass

Run 1's first check ran out of time, and so did a re-check of its saved history
with ten minutes instead of one. It was recorded as undecided, not as a pass:
`chaosctl` reports `UNKNOWN` and exits non-zero, because a history that could not
be decided has not been shown to be legal. Treating "I gave up" as "it passed" is
how a checker becomes decorative.

The explanation given at the time was that Porcupine's search is exponential in
concurrent operations and 326 unknown outcomes were too many. That was wrong. The
checker had a bug.

## The checker held lost reads to an answer nobody gave

A read whose answer never arrived claims nothing. The checker recorded it with an
empty result, and an empty result means "not found", so it had to find a moment
after the read began when the key was absent. Usually a later delete supplied one,
at the cost of a much longer search. When none did, a correct history was reported
as **NOT LINEARIZABLE**.

That happened on 27 December, in a [rolling upgrade](../rollout/) where the last
operations on a key were all lost. That run kept no history, so it was repeated
with the history saved: the old checker called it illegal and the fixed one
decided it in 130 ms. A two-operation history — one write, then one read that got
no answer — reproduces it, and is now a regression test and a seeded mutation.

Lost reads are now left out of the search. Lost *writes* are still kept, since a
write that timed out may have taken effect.

Every history here was then re-checked from disk with `chaosctl --check`. All
eleven are linearizable, including run 1. The error was in the safe direction: it could
condemn a correct history, or fail to decide one, and never pass a wrong one.

Each run's fault log is the `chaos-*.log` beside its history. Run 5 is
[`chaos-20260920-163710.log`](chaos-20260920-163710.log) and
[`history-20260920-163827.json`](history-20260920-163827.json); runs 6 to 11 are
the files dated `20261227`, in order.
