package transport

import (
	"errors"
	"fmt"

	"github.com/sAchin-680/raftkv/codec"
	raftpb "github.com/sAchin-680/raftkv/proto/raftpb"
	"github.com/sAchin-680/raftkv/raft"
)

// A snapshot is the whole state machine, and the state machine has no size
// limit. A gRPC message does. Sending the image as one message works until the
// first time it does not, and then it fails in the worst way available: the
// receiver refuses the message for its size, the leader retries the same
// message later, it is refused again, and a follower that fell behind the start
// of the log never catches up.
//
// So the transport splits a large snapshot into chunks on the way out and joins
// them back together on the receiving stream. The consensus core never sees a
// chunk. It sends and receives whole snapshots, which keeps the core — and the
// simulator, which replaces this transport entirely — exactly as they were.

// defaultSnapshotChunkSize is how much state machine data rides in one chunk.
//
// Small enough that a chunk never competes with the message size limit, large
// enough that the per-message overhead is negligible.
const defaultSnapshotChunkSize = 1 << 20

// defaultMaxMessageSize bounds any one message between peers, in both
// directions.
//
// It has to admit the largest single log entry, because an AppendEntries
// carrying one entry cannot be split further. The KV store accepts keys up to
// 1 MiB and values up to 16 MiB, so 32 MiB leaves room for the framing around
// the largest command it will ever produce.
const defaultMaxMessageSize = 32 << 20

var errChunkOutOfSequence = errors.New("transport: snapshot chunk out of sequence")

// encode renders a core message as the one or more wire messages that carry
// it: a single message for everything except a snapshot larger than one chunk.
func encode(m raft.Message, chunkSize int) ([]*raftpb.RaftMessage, error) {
	if m.Type != raft.MsgSnapshotReq || m.Snapshot == nil || len(m.Snapshot.Data) <= chunkSize {
		p, err := toProto(m)
		if err != nil {
			return nil, err
		}
		return []*raftpb.RaftMessage{p}, nil
	}

	snap := m.Snapshot
	conf := codec.ConfigurationToProto(snap.Config)
	total := len(snap.Data)

	out := make([]*raftpb.RaftMessage, 0, (total+chunkSize-1)/chunkSize)
	for off := 0; off < total; off += chunkSize {
		end := min(off+chunkSize, total)
		out = append(out, &raftpb.RaftMessage{
			From: uint64(m.From),
			To:   uint64(m.To),
			Payload: &raftpb.RaftMessage_SnapshotChunk{SnapshotChunk: &raftpb.InstallSnapshotChunk{
				Term:              uint64(m.Term),
				LeaderId:          uint64(m.From),
				LastIncludedIndex: uint64(snap.LastIncludedIndex),
				LastIncludedTerm:  uint64(snap.LastIncludedTerm),
				Config:            conf,
				TotalSize:         uint64(total),
				Offset:            uint64(off),
				Data:              snap.Data[off:end],
			}},
		})
	}
	return out, nil
}

// assembler rebuilds a chunked snapshot from one inbound stream.
//
// One per stream, so it needs no locking and cannot mix chunks from different
// senders. It holds at most one snapshot in progress: a sender only ever has one
// snapshot in flight to a given peer, and a new one starting means the old one
// was abandoned.
type assembler struct {
	first  *raftpb.InstallSnapshotChunk // the chunk that opened the transfer
	from   raft.NodeID
	to     raft.NodeID
	buf    []byte
	active bool
}

// add accepts one chunk. It reports the complete snapshot message once the last
// chunk has arrived, and an error when the chunk cannot continue the transfer
// in progress — in which case that transfer is abandoned.
func (a *assembler) add(p *raftpb.RaftMessage) (raft.Message, bool, error) {
	c := p.GetSnapshotChunk()
	if c == nil {
		return raft.Message{}, false, fmt.Errorf("transport: message from %d is not a snapshot chunk", p.GetFrom())
	}

	if c.GetOffset() == 0 {
		a.reset()
		a.first = c
		a.from = raft.NodeID(p.GetFrom())
		a.to = raft.NodeID(p.GetTo())
		a.active = true
		// Reserve what was announced, within reason. The total comes from the
		// sender and is checked against what actually arrives; it is not
		// trusted to size an allocation outright.
		a.buf = make([]byte, 0, min(c.GetTotalSize(), 64<<20))
	}

	if !a.active || !a.continues(c) {
		a.reset()
		return raft.Message{}, false, errChunkOutOfSequence
	}

	a.buf = append(a.buf, c.GetData()...)
	if got, want := uint64(len(a.buf)), a.first.GetTotalSize(); got > want {
		a.reset()
		return raft.Message{}, false, fmt.Errorf("transport: snapshot chunks total %d bytes, %d were announced", got, want)
	} else if got < want {
		return raft.Message{}, false, nil
	}

	snap := raft.Snapshot{
		LastIncludedIndex: raft.Index(a.first.GetLastIncludedIndex()),
		LastIncludedTerm:  raft.Term(a.first.GetLastIncludedTerm()),
		Config:            codec.ConfigurationFromProto(a.first.GetConfig()),
		Data:              a.buf,
	}
	m := raft.Message{
		Type:     raft.MsgSnapshotReq,
		From:     a.from,
		To:       a.to,
		Term:     raft.Term(a.first.GetTerm()),
		Snapshot: &snap,
	}
	if m.From == raft.None {
		m.From = raft.NodeID(a.first.GetLeaderId())
	}
	a.reset()
	return m, true, nil
}

// continues reports whether c is the next chunk of the transfer in progress:
// the same snapshot, from the same term, starting exactly where the data so far
// ends.
func (a *assembler) continues(c *raftpb.InstallSnapshotChunk) bool {
	f := a.first
	return c.GetTerm() == f.GetTerm() &&
		c.GetLastIncludedIndex() == f.GetLastIncludedIndex() &&
		c.GetLastIncludedTerm() == f.GetLastIncludedTerm() &&
		c.GetTotalSize() == f.GetTotalSize() &&
		c.GetOffset() == uint64(len(a.buf))
}

func (a *assembler) reset() { *a = assembler{} }
