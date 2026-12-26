# 0006 — A leader that loses its quorum stands down

## Status

Accepted.

## Context

A leader steps down when it sees a later term. A partitioned leader never sees
one: the nodes that moved on are exactly the ones it cannot hear. In the unit
test network, a leader cut off from its four peers was still leader 100,000
ticks later, beside the one that had replaced it.

That was never unsafe. It could not commit, and [read-index](0003-read-index.md)
refused its reads. It was unavailable while claiming otherwise:

- `/readyz` asks whether the node knows a leader. It did — itself — so traffic
  kept being routed to it.
- A write sent to it was accepted into its log and waited there until the
  client's deadline. Deadlines are not retried on another node, and the client
  remembers the last leader that worked, so a client that could still reach it
  kept going back.
- `raftkv_raft_has_leader` stayed at 1, so a cluster that had lost its quorum
  but not its leader did not raise `RaftKVNoLeader`.

## Decision

Once per election timeout, the leader checks that a quorum has answered it since
the last check. If not, it becomes a follower, in the same term, with no leader
known.

A quorum means what it means everywhere else, so in a joint configuration both
halves must have answered. Any reply in the leader's own term counts, including
a rejection: the question is whether the peer is there, not whether its log
matches.

It is not optional. A setting would add a second behaviour to verify, in exchange
for a mode nobody should run.

## Consequences

**What this buys.** A cut-off leader stands down within two election timeouts.
Writes waiting on it fail with an error the client retries elsewhere, carrying
the same session sequence, so one that did commit is not applied twice. The node
stops reporting ready, and the alert fires.

It also closed a gap in pre-vote. A node refuses a pre-vote while its election
timer is short, and a leader's timer was never reset, so a leader that had been
up for longer than a timeout would grant one against itself. The check resets it.

**What it costs.**

- A leader cut off briefly used to resume the moment the network healed. Now it
  may have stood down, and the cluster holds an election instead. Under the
  simulator's fault load, over the same 400 seeds, leader terms per run rise from
  6.2 to 10.3 and committed entries fall by 6%. With faults disabled the runs are
  identical, so the check does not fire on a healthy cluster.
- The leader must hear from its peers at least once per election timeout whatever
  else it is sending them. Snapshot transfers broke that: the leader sent nothing
  to a follower with a snapshot on its way, and the transport held everything
  behind the last chunk. A leader that needed that follower for its quorum would
  have stood down mid-transfer, won the next election and started again, for ever.
  Heartbeats now continue during a transfer, and travel between its chunks.

## Alternatives considered

**Leave it.** Safety does not depend on it. But every component that asks a node
whether it is part of a working cluster was being told yes by one that was not.

**Have the client time out faster and forget the leader.** It would help clients
of this library and nothing else: not readiness, not the alert, and not a client
written against the API directly.

**Fail readiness when no quorum has answered, without standing down.** The node
would still accept writes it cannot commit. The state that is wrong is the
leadership, so that is what should change.
