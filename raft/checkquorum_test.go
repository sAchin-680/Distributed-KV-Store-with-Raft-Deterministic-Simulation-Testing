package raft

import "testing"

// A leader that cannot reach a majority must stop leading by itself. Nothing
// will arrive to tell it to.
func TestLeaderWithoutAQuorumStepsDown(t *testing.T) {
	n := newNetwork(t, []NodeID{1, 2, 3, 4, 5})
	n.tickAll(40)
	leader := n.requireSingleLeader()
	term := leader.Term()

	n.isolate(leader.ID())
	n.tick(leader.ID(), 2*leader.cfg.ElectionTick)

	if leader.State() == Leader {
		t.Fatal("still leader two election timeouts after losing every peer")
	}
	if leader.Lead() != None {
		t.Errorf("names node %d as leader, want none known", leader.Lead())
	}

	// However long it stays cut off, it must not come back with a term that
	// forces the healthy side to hold an election.
	n.tick(leader.ID(), 200)
	if leader.Term() != term {
		t.Errorf("term went from %d to %d while partitioned", term, leader.Term())
	}
}

// Losing a minority is not losing the quorum.
func TestLeaderWithAQuorumStaysLeader(t *testing.T) {
	n := newNetwork(t, []NodeID{1, 2, 3, 4, 5})
	n.tickAll(40)
	leader := n.requireSingleLeader()
	term := leader.Term()

	n.isolate(n.followers(leader.ID())[:2]...)
	n.tickAll(300)

	if leader.State() != Leader || leader.Term() != term {
		t.Errorf("node %d is %s at term %d, want it still leader at term %d",
			leader.ID(), leader.State(), leader.Term(), term)
	}
}

// A healthy leader must not help depose itself. The candidate's log is as good
// as the leader's, so only the leader's own standing can refuse it.
func TestLongLivedLeaderRefusesAPreVote(t *testing.T) {
	n := newNetwork(t, []NodeID{1, 2, 3})
	n.tickAll(40)
	leader := n.requireSingleLeader()
	n.tickAll(100)

	err := leader.Step(Message{
		Type: MsgVoteReq, From: n.followers(leader.ID())[0], To: leader.ID(),
		Term: leader.Term() + 1, PreVote: true,
		LastLogIndex: leader.LastIndex(), LastLogTerm: leader.Term(),
	})
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	for _, m := range leader.Messages() {
		if m.Type == MsgVoteResp && m.Granted {
			t.Error("a leader with a live quorum granted a pre-vote against itself")
		}
	}
}

// A snapshot can take far longer than an election timeout to arrive. The
// follower receiving it is alive and answering, and may be the one the leader
// needs for its quorum.
func TestSlowSnapshotDoesNotCostTheLeaderItsQuorum(t *testing.T) {
	n := newNetwork(t, []NodeID{1, 2, 3})
	n.tickAll(40)
	leader := n.requireSingleLeader()
	term := leader.Term()

	others := n.followers(leader.ID())
	n.isolate(others[1])
	for range 10 * leader.cfg.ElectionTick {
		// Still in flight, and not yet due for a retry.
		leader.progress[others[0]].PendingSnapshot = leader.LastIndex()
		leader.progress[others[0]].SnapshotTicks = 0
		n.tickAll(1)
	}

	if leader.State() != Leader || leader.Term() != term {
		t.Errorf("node %d is %s at term %d, want it still leader at term %d",
			leader.ID(), leader.State(), leader.Term(), term)
	}

	// The same follower can vouch for the leader when a read asks.
	if err := leader.ReadIndex(9); err != nil {
		t.Fatalf("ReadIndex: %v", err)
	}
	n.deliver()
	if len(leader.ReadStates()) != 1 {
		t.Error("a read was not confirmed by a follower receiving a snapshot")
	}
}

// A member added just before a check has had no chance to answer.
func TestNewMemberIsNotCountedAsSilent(t *testing.T) {
	n := newNetwork(t, []NodeID{1})
	n.tickAll(40)
	leader := n.requireSingleLeader()
	for leader.electionElapsed != leader.cfg.ElectionTick-1 {
		n.tickAll(1)
	}

	if _, err := leader.ProposeConfChange(NewConfiguration([]NodeID{1, 2})); err != nil {
		t.Fatalf("ProposeConfChange: %v", err)
	}
	n.tickAll(1)
	if leader.State() != Leader {
		t.Error("stepped down one tick after adding a member that could not have answered yet")
	}
}
