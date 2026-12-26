package kvstore_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/sAchin-680/raftkv/kvstore"
	"github.com/sAchin-680/raftkv/raft"
)

func sessionSet(t *testing.T, clientID, seq uint64, key, value string) []byte {
	t.Helper()
	cmd, err := kvstore.SessionSetCommand(clientID, seq, []byte(key), []byte(value))
	if err != nil {
		t.Fatalf("SessionSetCommand: %v", err)
	}
	return cmd
}

func sessionDelete(t *testing.T, clientID, seq uint64, key string) []byte {
	t.Helper()
	cmd, err := kvstore.SessionDeleteCommand(clientID, seq, []byte(key))
	if err != nil {
		t.Fatalf("SessionDeleteCommand: %v", err)
	}
	return cmd
}

// Raft applies a command at least once, not exactly once. A client whose
// request times out cannot tell whether it committed, retries, and the same
// command reaches the log twice.
//
// For Set the map ends up right either way. The *history* does not: a write
// that completed once appears twice, and that history is not linearizable even
// though the data looks fine. The chaos runs check exactly that history.
func TestRetriedWriteIsAppliedOnce(t *testing.T) {
	s := kvstore.New()
	const client, seq = 7, 1

	first := apply(t, s, 1, sessionSet(t, client, seq, "k", "v"))
	if first.Duplicate {
		t.Error("the first application was reported as a duplicate")
	}

	// The same command again, at a different log index — which is exactly what
	// a retry produces.
	second := apply(t, s, 2, sessionSet(t, client, seq, "k", "v"))
	if !second.Duplicate {
		t.Error("a retried command was applied again instead of being recognized")
	}
}

// The case where duplication is visibly wrong, not just theoretically.
//
// Delete reports whether it removed anything. Applied twice, the retry would
// answer "no such key" for a delete that did remove one — a different answer to
// the same request.
func TestRetriedDeleteReplaysItsOriginalAnswer(t *testing.T) {
	s := kvstore.New()
	const client = 9

	apply(t, s, 1, sessionSet(t, client, 1, "k", "v"))

	first := apply(t, s, 2, sessionDelete(t, client, 2, "k"))
	if !first.Existed {
		t.Fatal("the first delete should have reported the key existed")
	}

	second := apply(t, s, 3, sessionDelete(t, client, 2, "k"))
	if !second.Existed {
		t.Error("the retry answered that the key did not exist; without " +
			"deduplication a client sees a different answer to the same request")
	}
	if !second.Duplicate {
		t.Error("the retry was not recognized as one")
	}
}

// A stale retry of an older request must not be re-applied either, or a
// long-delayed duplicate overwrites newer data.
// A command older than the last one applied must not overwrite newer data, and
// must not be answered as though it had been applied. The store cannot tell a
// late duplicate from a write that was overtaken and never happened.
func TestSequenceBelowTheLastIsStaleNotADuplicate(t *testing.T) {
	s := kvstore.New()
	const client = 3

	apply(t, s, 1, sessionSet(t, client, 1, "k", "first"))
	apply(t, s, 2, sessionSet(t, client, 2, "k", "second"))

	// The original attempt at sequence 1 finally arrives.
	late := apply(t, s, 3, sessionSet(t, client, 1, "k", "first"))
	if !late.Stale || late.Duplicate {
		t.Errorf("result is %+v, want it reported as stale and not as a duplicate", late)
	}
	if v, _ := s.Get([]byte("k")); string(v) != "second" {
		t.Errorf("value is %q, want \"second\" — a late duplicate overwrote newer data", v)
	}
}

func TestDifferentClientsAreIndependent(t *testing.T) {
	s := kvstore.New()

	apply(t, s, 1, sessionSet(t, 1, 1, "a", "from-one"))
	// Same sequence number, different client. Not a duplicate.
	result := apply(t, s, 2, sessionSet(t, 2, 1, "b", "from-two"))

	if result.Duplicate {
		t.Error("a different client's request was treated as a retry")
	}
	if s.Len() != 2 {
		t.Errorf("%d keys, want 2", s.Len())
	}
}

func TestWritesWithoutASessionAreNeverDeduplicated(t *testing.T) {
	s := kvstore.New()

	apply(t, s, 1, set(t, "k", "v"))
	result := apply(t, s, 2, set(t, "k", "v"))

	if result.Duplicate {
		t.Error("a write with no client id was deduplicated; there is nothing " +
			"to deduplicate it against")
	}
	if s.Sessions() != 0 {
		t.Errorf("%d sessions recorded for sessionless writes, want 0", s.Sessions())
	}
}

// Sessions are bounded, or a long-running cluster leaks memory in proportion to
// how many clients have ever connected.
func TestSessionsAreBounded(t *testing.T) {
	const limit = 8
	s := kvstore.NewWithSessionLimit(limit)

	for i := range 100 {
		apply(t, s, raft.Index(i+1), sessionSet(t, uint64(i+1), 1, fmt.Sprintf("k-%d", i), "v"))
	}

	if got := s.Sessions(); got > limit {
		t.Errorf("%d sessions retained, limit is %d", got, limit)
	}
	// The most recent clients are the ones worth keeping.
	if got := s.Sessions(); got != limit {
		t.Errorf("%d sessions retained, want exactly %d", got, limit)
	}
}

// Eviction changes state machine state, so every node must evict exactly the
// same sessions. Choosing by wall-clock time, or by ranging a Go map, would not
// be reproducible — and the divergence would be invisible until two replicas
// were compared.
func TestSessionEvictionIsDeterministic(t *testing.T) {
	build := func() *kvstore.Store {
		s := kvstore.NewWithSessionLimit(4)
		for i := range 40 {
			apply(t, s, raft.Index(i+1),
				sessionSet(t, uint64(i+1), 1, fmt.Sprintf("k-%d", i), "v"))
		}
		return s
	}

	first, err := build().Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for range 20 {
		again, err := build().Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if string(first) != string(again) {
			t.Fatal("two identical command sequences produced different state; " +
				"session eviction is not deterministic and replicas would diverge")
		}
	}
}

func TestSessionFieldsRoundTrip(t *testing.T) {
	raw := sessionSet(t, 1<<40, 1<<30, "key", "value")
	cmd, err := kvstore.DecodeCommand(raw)
	if err != nil {
		t.Fatalf("DecodeCommand: %v", err)
	}
	if cmd.ClientID != 1<<40 {
		t.Errorf("client id = %d, want %d", cmd.ClientID, uint64(1<<40))
	}
	if cmd.Sequence != 1<<30 {
		t.Errorf("sequence = %d, want %d", cmd.Sequence, uint64(1<<30))
	}
}

// ---------------------------------------------------------------------------
// Sessions and snapshots
// ---------------------------------------------------------------------------

// A node that restores from a snapshot must recognize a retry exactly as the
// replicas that applied the original did.
//
// The interleaving is the one that makes a missing session table visible in
// the data and not only in the history: a retry of client A's write lands after
// client B's later write to the same key. Every replica that remembers A's
// session treats the retry as a duplicate and keeps B's value. A replica that
// came back from a snapshot without the sessions applies the retry and holds
// A's value instead — with a log identical to everyone else's, so nothing in
// Raft can notice.
func TestRestoredNodeRecognizesARetryTheOthersRecognize(t *testing.T) {
	leader := kvstore.New()
	apply(t, leader, 1, sessionSet(t, 1, 5, "k", "from-a"))
	apply(t, leader, 2, sessionSet(t, 2, 1, "k", "from-b"))

	data, err := leader.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restored := kvstore.New()
	if err := restored.Restore(data, 2); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	// Client A never heard back, and retries.
	retry := sessionSet(t, 1, 5, "k", "from-a")
	onLeader := apply(t, leader, 3, retry)
	onRestored := apply(t, restored, 3, retry)

	if !onLeader.Duplicate {
		t.Fatal("precondition: the replica that applied the original must see a duplicate")
	}
	if !onRestored.Duplicate {
		t.Error("the restored replica applied a retry every other replica recognized; " +
			"the session table did not survive the snapshot")
	}
	want, _ := leader.Get([]byte("k"))
	got, _ := restored.Get([]byte("k"))
	if !bytes.Equal(got, want) {
		t.Errorf("replicas diverged on an identical log: restored k = %q, other k = %q", got, want)
	}
}

// A retried delete replays its original answer on a restored replica too, which
// means the stored result has to travel with the session.
func TestRestoredSessionReplaysTheOriginalAnswer(t *testing.T) {
	s := kvstore.New()
	apply(t, s, 1, sessionSet(t, 3, 1, "k", "v"))
	if !apply(t, s, 2, sessionDelete(t, 3, 2, "k")).Existed {
		t.Fatal("precondition: the delete removed the key")
	}

	data, err := s.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restored := kvstore.New()
	if err := restored.Restore(data, 2); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	again := apply(t, restored, 3, sessionDelete(t, 3, 2, "k"))
	if !again.Duplicate || !again.Existed {
		t.Errorf("retried delete on a restored replica = %+v, want the original "+
			"answer {Existed:true} replayed as a duplicate", again)
	}
}

// Restoring replaces the session table rather than merging into it. Sessions
// this node held from before the snapshot belong to a different point in
// history.
func TestRestoreReplacesSessions(t *testing.T) {
	s := kvstore.New()
	apply(t, s, 1, sessionSet(t, 4, 9, "stale", "v"))

	source := kvstore.New()
	apply(t, source, 1, set(t, "fresh", "v"))
	data, err := source.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := s.Restore(data, 1); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if s.Sessions() != 0 {
		t.Errorf("restore left %d sessions behind, want 0", s.Sessions())
	}
	if apply(t, s, 2, sessionSet(t, 4, 1, "k", "v")).Duplicate {
		t.Error("a session from before the snapshot suppressed a new command")
	}
}

// Snapshots written before the session table was captured hold the map and
// nothing after it. They still have to restore, or a node upgraded across this
// change could not start from its own disk.
func TestSnapshotWithoutASessionSectionStillRestores(t *testing.T) {
	// The earlier format, written out by hand: one key, "k" = "v".
	legacy := []byte{1, 1, 'k', 1, 'v'}

	s := kvstore.New()
	if err := s.Restore(legacy, 7); err != nil {
		t.Fatalf("Restore of a snapshot without sessions: %v", err)
	}
	if v, ok := s.Get([]byte("k")); !ok || string(v) != "v" {
		t.Errorf("k = %q, %v; want \"v\", true", v, ok)
	}
	if s.Sessions() != 0 {
		t.Errorf("sessions = %d, want 0", s.Sessions())
	}
}

func TestTruncatedSessionSectionIsAnError(t *testing.T) {
	s := kvstore.New()
	apply(t, s, 1, sessionSet(t, 1<<40, 1<<30, "k", "v"))
	data, err := s.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for cut := 1; cut <= 4; cut++ {
		if err := kvstore.New().Restore(data[:len(data)-cut], 1); err == nil {
			t.Errorf("restoring a snapshot with %d bytes cut off succeeded", cut)
		}
	}
}
