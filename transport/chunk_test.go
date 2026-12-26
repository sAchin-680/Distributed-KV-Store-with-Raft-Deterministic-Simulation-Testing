package transport

import (
	"bytes"
	"errors"
	"testing"
	"time"

	raftpb "github.com/sAchin-680/raftkv/proto/raftpb"
	"github.com/sAchin-680/raftkv/raft"
)

func snapshotMessage(size int) raft.Message {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 7)
	}
	return raft.Message{
		Type: raft.MsgSnapshotReq, From: 1, To: 2, Term: 6,
		Snapshot: &raft.Snapshot{
			LastIncludedIndex: 900, LastIncludedTerm: 5,
			Config: raft.NewConfiguration([]raft.NodeID{1, 2, 3}, 4),
			Data:   data,
		},
	}
}

func assertSnapshotEqual(t *testing.T, got, want raft.Message) {
	t.Helper()
	if got.Type != want.Type || got.From != want.From || got.To != want.To || got.Term != want.Term {
		t.Fatalf("envelope = %s, want %s", got, want)
	}
	g, w := got.Snapshot, want.Snapshot
	if g == nil {
		t.Fatal("reassembled message carries no snapshot")
	}
	if g.LastIncludedIndex != w.LastIncludedIndex || g.LastIncludedTerm != w.LastIncludedTerm {
		t.Errorf("boundary = (%d, %d), want (%d, %d)",
			g.LastIncludedIndex, g.LastIncludedTerm, w.LastIncludedIndex, w.LastIncludedTerm)
	}
	if !g.Config.Equal(w.Config) {
		t.Errorf("config = %s, want %s", g.Config, w.Config)
	}
	if !bytes.Equal(g.Data, w.Data) {
		t.Errorf("data differs: got %d bytes, want %d", len(g.Data), len(w.Data))
	}
}

// A snapshot that fits in one chunk goes out exactly as it always did, so a
// node that predates chunking still understands it.
func TestSmallSnapshotIsSentWhole(t *testing.T) {
	parts, err := encode(snapshotMessage(100), 1000)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if len(parts) != 1 || parts[0].GetSnapshotRequest() == nil {
		t.Fatalf("got %d parts (chunked: %v), want one InstallSnapshotRequest",
			len(parts), parts[0].GetSnapshotChunk() != nil)
	}
}

func TestLargeSnapshotIsChunkedAndReassembled(t *testing.T) {
	want := snapshotMessage(3500) // three full chunks and a partial one
	parts, err := encode(want, 1000)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if len(parts) != 4 {
		t.Fatalf("got %d chunks, want 4", len(parts))
	}

	var a assembler
	for i, p := range parts {
		got, complete, err := a.add(p)
		if err != nil {
			t.Fatalf("chunk %d: %v", i, err)
		}
		if complete != (i == len(parts)-1) {
			t.Fatalf("chunk %d: complete = %v", i, complete)
		}
		if complete {
			assertSnapshotEqual(t, got, want)
		}
	}
}

// A missing chunk abandons the transfer rather than delivering a snapshot with
// a hole in it. The leader retries the whole snapshot later.
func TestMissingChunkAbandonsTheTransfer(t *testing.T) {
	parts, _ := encode(snapshotMessage(3500), 1000)

	var a assembler
	if _, _, err := a.add(parts[0]); err != nil {
		t.Fatalf("first chunk: %v", err)
	}
	if _, complete, err := a.add(parts[2]); !errors.Is(err, errChunkOutOfSequence) || complete {
		t.Fatalf("a chunk after a gap: complete=%v err=%v, want it refused", complete, err)
	}
	// Nothing after the gap can complete it either.
	if _, complete, err := a.add(parts[3]); err == nil || complete {
		t.Fatalf("the final chunk completed a transfer with a hole in it")
	}
}

// A chunk that belongs to a different snapshot does not continue this one.
func TestChunkFromAnotherSnapshotIsRefused(t *testing.T) {
	first, _ := encode(snapshotMessage(3500), 1000)
	other := snapshotMessage(3500)
	other.Snapshot.LastIncludedIndex = 950
	second, _ := encode(other, 1000)

	var a assembler
	if _, _, err := a.add(first[0]); err != nil {
		t.Fatalf("first chunk: %v", err)
	}
	if _, _, err := a.add(second[1]); !errors.Is(err, errChunkOutOfSequence) {
		t.Fatalf("a chunk of a different snapshot was accepted: %v", err)
	}
}

// A new snapshot starting replaces one abandoned partway, and completes.
func TestNewTransferReplacesAnAbandonedOne(t *testing.T) {
	stale, _ := encode(snapshotMessage(3500), 1000)
	want := snapshotMessage(2500)
	want.Snapshot.LastIncludedIndex = 1200
	fresh, _ := encode(want, 1000)

	var a assembler
	for _, p := range stale[:2] {
		if _, _, err := a.add(p); err != nil {
			t.Fatalf("stale chunk: %v", err)
		}
	}
	var got raft.Message
	var complete bool
	for i, p := range fresh {
		var err error
		if got, complete, err = a.add(p); err != nil {
			t.Fatalf("fresh chunk %d: %v", i, err)
		}
	}
	if !complete {
		t.Fatal("the fresh transfer never completed")
	}
	assertSnapshotEqual(t, got, want)
}

func TestChunksExceedingTheAnnouncedSizeAreRefused(t *testing.T) {
	parts, _ := encode(snapshotMessage(1500), 1000)
	parts[1].GetSnapshotChunk().Data = append(parts[1].GetSnapshotChunk().GetData(), 0)

	var a assembler
	if _, _, err := a.add(parts[0]); err != nil {
		t.Fatalf("first chunk: %v", err)
	}
	if _, complete, err := a.add(parts[1]); err == nil || complete {
		t.Fatal("chunks larger than the announced total were accepted")
	}
}

func TestChunkWithoutATransferInProgressIsRefused(t *testing.T) {
	parts, _ := encode(snapshotMessage(2500), 1000)
	var a assembler
	if _, _, err := a.add(parts[1]); !errors.Is(err, errChunkOutOfSequence) {
		t.Fatalf("a middle chunk with no transfer in progress: %v", err)
	}
	if _, _, err := a.add(&raftpb.RaftMessage{}); err == nil {
		t.Fatal("a message that is not a chunk was accepted by the assembler")
	}
}

// ---------------------------------------------------------------------------
// Over a real connection
// ---------------------------------------------------------------------------

// Both of these exceed gRPC's default 4 MiB message limit, which is what the
// transport used to run with. A snapshot that size was refused on every
// attempt, so a follower behind the start of the leader's log could never
// catch up once the state machine outgrew it.
func TestSnapshotLargerThanTheDefaultMessageLimitArrives(t *testing.T) {
	a, b := newPair(t)
	want := snapshotMessage(9 << 20)

	got := sendUntilDeliveredWithin(t, a, b, want, 30*time.Second)
	assertSnapshotEqual(t, got, want)
}

// A single entry cannot be split, so the message limit has to admit the
// largest one the KV store accepts.
func TestEntryLargerThanTheDefaultMessageLimitArrives(t *testing.T) {
	a, b := newPair(t)
	cmd := bytes.Repeat([]byte("v"), 6<<20)
	want := raft.Message{
		Type: raft.MsgAppendReq, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 3,
		Entries: []raft.LogEntry{{Index: 5, Term: 3, Type: raft.EntryNormal, Command: cmd}},
	}

	got := sendUntilDeliveredWithin(t, a, b, want, 30*time.Second)
	if len(got.Entries) != 1 || !bytes.Equal(got.Entries[0].Command, cmd) {
		t.Fatalf("entry did not arrive intact: %d entries", len(got.Entries))
	}
}

// sendUntilDeliveredWithin is sendUntilDelivered with a longer patience and a
// slower resend, because each attempt here is megabytes.
func sendUntilDeliveredWithin(t *testing.T, from, to Transport, m raft.Message, d time.Duration) raft.Message {
	t.Helper()
	deadline := time.After(d)
	for {
		from.Send(m)
		select {
		case got, ok := <-to.Recv():
			if !ok {
				t.Fatal("transport closed")
			}
			return got
		case <-time.After(500 * time.Millisecond):
		case <-deadline:
			t.Fatalf("message never arrived within %s", d)
		}
	}
}

// A heartbeat queued behind a large snapshot must not wait for its last chunk.
func TestHeartbeatsTravelBetweenSnapshotChunks(t *testing.T) {
	a, b := newPair(t)

	// Wait for the stream. This is resent until it lands, so copies of it can
	// still be arriving below; the term tells them apart.
	probe := raft.Message{Type: raft.MsgAppendReq, From: 1, To: 2, Term: 1}
	sendUntilDelivered(t, a, b, probe)

	heartbeat := raft.Message{Type: raft.MsgAppendReq, From: 1, To: 2, Term: 7}
	a.Send(snapshotMessage(64 << 20))
	a.Send(heartbeat)

	next := func() raft.Message {
		for {
			if m := recvWithin(t, b, 30*time.Second); m.Term != probe.Term {
				return m
			}
		}
	}
	if m := next(); m.Type != raft.MsgAppendReq {
		t.Fatalf("%s arrived first, want the heartbeat sent during the transfer", m.Type)
	}
	if m := next(); m.Type != raft.MsgSnapshotReq || len(m.Snapshot.Data) != 64<<20 {
		t.Fatalf("%s arrived second, want the snapshot intact", m.Type)
	}
}
