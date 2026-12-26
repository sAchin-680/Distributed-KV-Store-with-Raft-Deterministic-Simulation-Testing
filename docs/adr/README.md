# Architecture decision records

Short documents recording decisions that were expensive to make and would be
expensive to reverse — the reasoning, the alternatives, and what the decision
costs. Not a design document: an ADR captures *why*, at a moment in time. The
decision and its reasoning are not rewritten afterwards; a record is marked
superseded instead. A statement of fact that turns out to be wrong is corrected
in place, and the correction is noted under Status.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-pure-deterministic-core.md) | The consensus core is a pure state machine with no clock, I/O or goroutines | Accepted |
| [0002](0002-synchronous-persistence.md) | Persist synchronously in the core, accepting that write throughput is bounded by fsync | Accepted |
| [0003](0003-read-index.md) | Read-index for linearizable reads, rather than naive leader reads or a lease | Accepted |
| [0004](0004-statefulset-not-deployment.md) | StatefulSet rather than Deployment, and the two settings that are required | Accepted |
| [0005](0005-snapshot-size.md) | Chunk large snapshots in the transport; keep the capture synchronous within a measured margin | Accepted |
| [0006](0006-check-quorum.md) | A leader that has not heard from a quorum for an election timeout stands down | Accepted |

## Format

```text
#  Title

## Status
Proposed | Accepted | Superseded by NNNN

## Context
The forces at play. What makes this a decision rather than an obvious choice.

## Decision
What was chosen, stated plainly.

## Consequences
What this buys, and what it costs. The costs are the part worth writing down —
they are what a future reader needs in order to judge whether the decision still
holds.

## Alternatives considered
What else was on the table and why it lost.
```
