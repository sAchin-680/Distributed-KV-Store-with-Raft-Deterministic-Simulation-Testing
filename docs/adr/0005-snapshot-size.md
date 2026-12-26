# 0005 — Large snapshots: chunk the transfer, keep the capture synchronous

## Status

Accepted, with a measured margin and a planned revisit.

Amended 2026-12-27: heartbeats now travel between the chunks of a snapshot, which
[check-quorum](0006-check-quorum.md) depends on.

## Context

A snapshot is the whole state machine, and nothing bounds the state machine's
size. Two separate costs grow with it.

**Transfer.** InstallSnapshot sent the image as one gRPC message, under gRPC's
default 4 MiB receive limit. Past that size every attempt was refused, the
leader retried the identical message later, and a follower that had fallen
behind the start of the leader's log could never catch up. Nothing failed
loudly: the follower simply stayed behind. The same limit refused any
AppendEntries carrying an entry over 4 MiB, which the store accepts, and the
per-message entry cap said nothing about bytes, so a handful of large values
could make one message too big to send.

**Capture.** The driver serializes the state machine and writes the snapshot to
bbolt on its run goroutine. Nothing else runs there meanwhile: no ticks, no
heartbeats, no replies. The stall has to stay well under an election timeout,
or followers campaign against a leader that is merely busy.

## Decision

**Chunk the transfer, in the transport.** A snapshot larger than 1 MiB is split
into `InstallSnapshotChunk` messages and reassembled on the receiving stream,
which delivers in order. The consensus core still sends and receives whole
snapshots, so the core and the simulator are unchanged. A chunk out of sequence
abandons the transfer, and the leader retries the whole snapshot on its existing
retry timer, exactly as it does for a snapshot that was lost. Chunks are a new
message type rather than new fields on the old one, so a node that predates them
drops a chunk as unrecognized instead of installing a fragment as a complete
snapshot during a rolling upgrade.

**Bound every message.** AppendEntries is capped at 1 MiB of command bytes as
well as 64 entries, always carrying at least one entry so an oversized one can
still replicate. The peer and client message limits are 32 MiB, enough for the
largest single command the store accepts (a 1 MiB key and a 16 MiB value).

**Keep the capture synchronous**, because the measured stall leaves a margin.

`BenchmarkSnapshot` and `BenchmarkBoltSaveSnapshot`, Apple M4 Pro, median of 3:

| Keys (100-byte values) | Image | Serialize | Persist (fsync) | Total stall |
| --- | --- | --- | --- | --- |
| 10,000 | 1.1 MiB | 2.2 ms | 10 ms | ~12 ms |
| 100,000 | 10.9 MiB | 18 ms | 13 ms | ~31 ms |
| 1,000,000 | 108.8 MiB | 259 ms | 46 ms | ~305 ms |

With the default 100 ms tick, the election timeout is 1–2 s. A million keys
stalls the leader for about a third of the shortest timeout. The stall delays
one or two heartbeats; it does not cost a leader change.

## Consequences

**What this buys.** A follower can catch up from a snapshot of any size, and no
entry the store accepts is refused by the network. The verified core is
untouched by either change.

**What it costs.**

- The stall grows linearly. At roughly three million keys of this shape it
  reaches the shortest election timeout, and a leader taking a snapshot would
  start losing its leadership to it.
- The state machine is entirely in memory, and a snapshot briefly needs a second
  copy of it, serialized.
- Heartbeats have to travel between the chunks. Queued behind the whole transfer,
  they left the follower hearing nothing until the last chunk landed, and with
  [check-quorum](0006-check-quorum.md) that silence could cost the leader its
  quorum. The transport now sends whatever is waiting after each chunk, so the
  longest wait is one chunk rather than one snapshot.
- A transfer interrupted partway restarts from the beginning. Resuming from an
  offset would need the follower to report what it holds, which is more protocol
  than a rare event justifies.

## Revisit when

The stall measured on a real workload exceeds a third of the election timeout,
or the state machine outgrows memory. The first step is to capture a
point-in-time copy on the run goroutine and serialize and persist it on another,
handing the finished snapshot back to the run loop to install. That needs the
core to accept a snapshot at an index below the current applied index, and it
moves work off the goroutine the simulator models, so it should come with a
simulator scenario that delays snapshot completion.

## Alternatives considered

**Chunking in the core**, as the paper's InstallSnapshot RPC describes with
offset and done fields. Rejected because it adds per-peer transfer state to the
core and to the simulator, to solve a problem that exists only because a real
transport has a message size limit. The simulator's queue has none.

**Raising the message limit alone.** Rejected: it moves the cliff rather than
removing it.

**Asynchronous capture now.** Deferred, for the reason above: the margin is
measured, and the change touches the part of the system the simulator verifies.
