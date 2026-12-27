# What the simulator catches that an integration test wouldn't

A consensus bug does not announce itself. It is a stale read served once, under a partition that healed a second later. It is a committed entry quietly replaced during an election nobody noticed. By the time anything is visibly wrong, the evidence is gone — the partition is over, the leader has changed, and the logs show a cluster that looks fine.

This is a note about why that makes ordinary testing insufficient for this class of system, and what the real bugs found here actually looked like — including the ones the simulator did not find.

## The problem with testing consensus normally

An integration test starts some nodes, does something disruptive, and asserts the cluster survived. That is a reasonable thing to do and this project does it too. But consider what it actually samples.

Raft's correctness depends on the *interleaving* — the order in which messages arrive, which ones are lost, which node's timer fires first. A five-node cluster exchanging a few hundred messages has more possible orderings than there are atoms in anything worth comparing it to. An integration test takes one sample from that space, chosen not deliberately but by whatever the OS scheduler happened to do on that machine, that afternoon.

Run it a thousand times and you have a thousand samples, all clustered tightly around the same region: whatever orderings a healthy laptop with a fast loopback interface tends to produce. The orderings where consensus breaks are not in that region. They are the ones where a message from two terms ago arrives after a snapshot has already discarded the entries it refers to — and a fast, reliable network almost never produces those.

Three specific things make it worse:

**Failures are rare and the assertions are weak.** A test that checks "the cluster still responds" will pass through a genuine safety violation as long as the cluster recovers. Two leaders in one term, if both step down before anyone notices, looks exactly like a normal election.

**When it does fail, you cannot get it back.** A flaky consensus test that fails once in four hundred CI runs is worse than no test, because nobody can act on it. The scheduling that produced it is gone, the timing is unrepeatable, and the usual outcome is a retry annotation.

**The interesting states take a long time to reach.** Log compaction only matters once a log is long enough to compact. A follower needing a snapshot only happens when it falls behind the leader's log floor. Reaching those states in real time means running a cluster for hours.

## What the simulator does instead

The consensus core is pure: no clock, no goroutines, no channels, no I/O. It is a function from (current state, incoming message) to (new state, outgoing messages). Everything that would make it nondeterministic lives outside it, in a driver that the simulator replaces.

That single constraint buys three things.

**The whole schedule is data.** Message delivery order, message loss, partitions, node crashes, clock advance — all decided by a seeded PRNG in a discrete-event loop. Not "roughly random", but *exactly* determined by one integer.

**Time is virtual.** An election timeout is a counter, not a wall-clock wait. The cluster experiences hours of operation in seconds of CPU, so the states that need a long-running cluster are reachable in the first second of the run.

**Every state is inspectable.** There is no concurrency, so safety properties are checked after every single event rather than at the end. At most one leader per term. No committed entry ever changes. The commit index never decreases. Applied never exceeds committed. A violation is caught at the event that caused it, not three seconds later when a client notices.

The campaign this produces:

```
$ simctl fuzz --count=10000
ran 10000 seeds in 3m22.586s (49 seeds/sec, 11517534 entries committed,
                             1618129913 events)
no safety violations
```

**83 hours of simulated cluster time in under four minutes** — 1,481× real time — across 1.6 billion events, with every safety property checked after each one.

## One integer reproduces any failure

This is the property that makes the rest worth having.

```
$ for i in 1 2 3; do simctl run --seed=2; done
seed 2: ok — 216429 events in 97.419ms (30000ms virtual), 1284 entries committed
  across 8 leader terms, 10 crashes, 9 restarts, 12 partitions, 128 snapshots
  taken, 70 sent, 0 membership changes, 100949 msgs (4167 dropped, 1941
  duplicated), trace ed30c5987039c5dc
seed 2: ok — 216429 events in 94.296ms ... trace ed30c5987039c5dc
seed 2: ok — 216429 events in 94.398ms ... trace ed30c5987039c5dc
```

Identical event count and identical trace hash on every run. The wall-clock time
differs because that is the only thing not simulated.

A failure is pinned the same way. Seeds that once failed now pass, so the
demonstration uses the negative control — durability deliberately broken, which
*must* produce violations:

```
$ for i in 1 2 3; do simctl run --seed=3 --disk-loss=0.5; done
safety violation [committed-entries-never-change] at t=20111ms (seed 3):
  committed index 178 changed: node 1 committed term 4 (e3b0c442) at t=4844ms,
  node 4 now has term 18 (cfca584c)
```

The same violation, at the same index, at the same millisecond, every time — on
any machine, indefinitely. Add a print statement and it reappears with the print
statement in it. A randomized test that cannot do this reports failures nobody
can act on.

## The bugs, and what found each

Each of these is a real defect in this implementation, and each is now a named regression test and a seeded mutation. They are not all the simulator's. One is; the others are here because where a bug was found says as much about the testing as the bug does.

| Bug | Found by |
| --- | --- |
| Delayed append scanned for conflicts after compaction | the simulator, seed 188 |
| Refused pre-vote handed out an inflated term | a handwritten unit test, before the simulator existed |
| Log floor conflated with the snapshot boundary | building snapshotting, in bbolt code the simulator does not run |
| State machine not restored on restart | building snapshotting, in driver code the simulator does not run |
| Snapshot left out client sessions | review |
| Snapshot recorded the wrong configuration | review |
| Shared client lost acknowledged writes | review |

### A refused pre-vote handed the candidate an inflated term

Found by a handwritten test asserting that the leader must still be leader, at the same term, after a partitioned node returns. The simulator did not exist yet.

Pre-vote exists to stop a partitioned node from disrupting a healthy cluster. A node that cannot reach anyone asks "would you vote for me at term+1?" before actually incrementing its term — so when the partition heals, it has not forced a pointless election.

The refusal replied with the *hypothetical* term it had been asked about. So a node refusing to disrupt the cluster handed the candidate exactly the inflated term the mechanism exists to prevent, and the healthy leader was deposed by a node that had just been told no.

This is the worst kind of bug: the feature appears to work. Pre-vote was running, the refusals were correct, and the disruption happened anyway. An integration test asserting "the cluster elects a leader" passes — a leader *is* elected, just needlessly, and only under a partition that has since healed.

### A delayed append below the commit index was scanned for conflicts

Found at **seed 188**, and reproduced exactly from that integer throughout diagnosis.

An `AppendEntries` delayed long enough to arrive after the receiver had compacted its log was checked for conflicts against entries that no longer existed. An entry that is merely *unknown* was reported as *conflicting*, and the node refused it as an attempt to overwrite its committed prefix.

Before compaction existed, this code was correct: the old entries were still there, the scan verified them, and it correctly found no conflict. Compaction is what turned a valid check into an invalid one, and the bug only appears when a message is delayed *across* a compaction — which needs a log long enough to compact and a message delayed long enough to span it. On a real network, essentially never. In virtual time, at seed 188.

### The storage layer conflated the log floor with the snapshot boundary

Not a simulator find: it runs on a map, not on bbolt.

These are the same number right up until a leader keeps a tail of entries past the snapshot it has taken. Once they diverged, `Compact` concluded it had already run and silently did nothing.

Nothing failed. No error was returned, no assertion fired. The log grew forever behind a snapshot that claimed to have shortened it — a disk-space leak that would take days to notice in production and is invisible to any test that does not specifically check the log actually got shorter.

### A restarting node never restored its state machine from its own snapshot

Not a simulator find either: this is the node driver, which the simulator replaces.

Without compaction, a restarting node replays its entire log and arrives at the right state anyway. That is why this hid: the code path was wrong and the outcome was right, for as long as nothing was ever discarded.

Once compaction existed, the entries were gone. The node came back holding a fraction of its state and reported itself healthy. Silently — the node is up, it answers, it participates in elections. It simply has the wrong data.

## One finding that was not a bug

Eleven seeds reported state machine divergence. The cause was the simulator's own model of a state machine, not a defect in Raft.

It is recorded here as what it was. A tool that reports its own bugs as findings is a tool whose findings cannot be trusted, and the temptation to count eleven seeds as eleven catches is exactly the pressure worth naming.

## What this does not cover

The simulator proves things about the *algorithm*. It says nothing about the implementation around it, because it replaces gRPC with an in-memory queue, bbolt with a map, and the Go scheduler with a single-threaded loop. Bugs in any of those are invisible to it — by construction, since removing them is what makes it deterministic.

### Three bugs no test found

All three were found later, by reading the code. Two sat outside what the
simulator runs; the other was inside it.

**The state machine snapshot left out client sessions.** Sessions decide what a
retried write does, so they are replicated state as much as the keys are. A node
restored from a snapshot came back with an empty session table and would apply a
retry every other replica recognized as a duplicate. When that retry lands after
a later write to the same key, the replicas hold different values with an
identical log, and nothing in Raft can notice. The simulator never runs the KV
store — it applies entries to a model of its own — so the table it would have
had to compare did not exist there.

**A snapshot recorded the configuration in force, not the one at its
boundary.** A membership change takes effect on append, so a node holding an
uncommitted change past its applied index wrote that change into its snapshot.
Once a later leader truncates the entry and compaction removes the rest of the
log, the snapshot is the only authority on membership left, and it names a
cluster nobody agreed to. This one *is* inside the simulator's reach, and ten
thousand seeds never produced the sequence that exposes it: an uncommitted
change, a snapshot taken under it, a truncation, and no later change to
supersede it. A randomized search finds what its fault distribution makes
likely, not everything that is possible.

**Goroutines sharing one client lost writes.** The state machine remembers only
the last sequence number each client used, and treated anything lower as a
duplicate. Two writes in flight on one client can reach the log in either order,
so the overtaken one was dropped — and acknowledged, with the stored answer of a
different command. Eight goroutines making 400 writes lost between 144 and 183
of them, with no error. The chaos runs could have seen this and did not, because
every worker was given a client of its own: the harness used the client the way
its author would, not every way its API allowed. Writes on a session are now
serialized by the client, and an overtaken one is refused rather than
acknowledged.

That gap is covered separately, by running a real cluster in containers under `tc`/`netem` packet loss and `iptables` partitions, recording every client operation, and checking the resulting history is linearizable with Porcupine. Those runs cannot be replayed — the faults are real and the scheduling is the kernel's — but they see everything the simulator's stand-ins hide.

Repeating the rolling upgrades in December 2026 showed why both are worth running again after a change. The cluster replaced its leader in just over a second, and its clients did not notice for another 45: they were waiting on the old pod's address, which answers nothing. No simulated run could have shown that, because the simulator has no client and no addresses. The [rollout report](rollout/) has the details, including a bug in the linearizability checker that made the same run look like a consistency violation.

Neither replaces the other:

| | simulator | chaos and linearizability |
| --- | --- | --- |
| Checks | algorithm safety, after every event | client-visible history |
| Sees | every node's internal state | only what a client could observe |
| Network | modelled | real gRPC, real kernel |
| Storage | a map | real bbolt, real fsync |
| Reproducible | from one integer | no |
| Speed | 1,481× real time | real time |

## How the test suite is checked

A test that cannot fail is indistinguishable from one that passes, so the suite is checked against 33 seeded mutations — plausible mistakes, each paired with the test that must catch it. If a mutation survives, that test is decorative.

This found three. A conflict-hint test that measured nothing at all, and two pre-vote tests that were over-determined — they passed whether or not the bug they were named after was present.

The gate also had a hole of its own. It judged a mutation by the exit code of `go test`, and a package that fails to compile exits non-zero without running a test. Two mutations had only ever been "caught" that way. One of them hid a fourth decorative test: the session-eviction test compared snapshot bytes, and the snapshot did not contain sessions, so it could not have seen eviction go wrong. A mutation that does not compile is now reported as broken and fails the gate.

Without that check, the natural conclusion from a green suite would have been "the tests pass". The accurate one was "three of these tests would pass no matter what the code did".

---

Reproduce any of this:

```bash
make fuzz FUZZ_SEEDS=10000       # the campaign
make replay SEED=2               # one execution, exactly
make mutation                    # 33/33, and what each models
bin/simctl fuzz --count=1000 --disk-loss=0.5 --max-failures=0   # the negative control: 710/1000 fail
```

The negative control matters as much as the campaign. Breaking a documented assumption — losing acknowledged writes on disk — must produce violations, or the checker is not checking anything. It does.
