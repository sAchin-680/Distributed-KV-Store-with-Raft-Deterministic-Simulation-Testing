#!/usr/bin/env python3
"""Mutation testing for the consensus core.

A passing test proves nothing until you have watched it fail. This script
introduces a known bug, runs the test that is supposed to catch it, and reports
whether the test actually noticed.

Each mutation below is a real mistake — most of them are the classic ones people
make implementing Raft from the paper. If a mutation survives, the test named
after it is decorative and the property it claims to protect is unguarded.

A mutation has to compile for its result to mean anything. One that breaks the
build makes `go test` fail without running a test, and is reported as BROKEN
rather than credited to the test it names.

This has caught three decorative tests in this repository, and one mutation that
was only ever "caught" because it stopped the package compiling.

Usage:
    scripts/mutation-check.py            # run every mutation
    scripts/mutation-check.py --list     # show them without running
    scripts/mutation-check.py -k commit  # only mutations matching a substring
"""

from __future__ import annotations

import argparse
import pathlib
import subprocess
import sys
from dataclasses import dataclass

ROOT = pathlib.Path(__file__).resolve().parent.parent

GREEN, RED, YELLOW, DIM, RESET = "\033[32m", "\033[31m", "\033[33m", "\033[2m", "\033[0m"


@dataclass
class Mutation:
    name: str
    """Stable identifier: <area>/<what the mutated code does wrong>.

    The area prefix groups the report and makes `-k election` mean something.
    The remainder is always a third-person description of the *defect*, not of
    the fix or the test — consistent voice, so a report reads as a list of
    things that would be wrong rather than a mixture of states and actions.

    These appear in CI logs, so treat them as stable identifiers: rename only
    when the mutation itself changes.
    """

    file: str
    old: str
    new: str

    expect: str
    """Go test name pattern that must fail once the mutation is applied."""


    why: str
    """What breaks in a real cluster if this mutation ships."""

    pkg: str = "./raft/"
    """Package holding that test.

    Needed because `go test -run` exits 0 when the pattern matches nothing, so
    pointing at the wrong package reports every mutation as surviving. That is
    exactly what happened the first time a mutation outside the core was added.
    """


MUTATIONS: list[Mutation] = [
    Mutation(
        name="election/restriction-compares-index-before-term",
        file="raft/log.go",
        old="""	myTerm := l.lastTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIdx >= l.lastIndex()""",
        new="""	if lastIdx != l.lastIndex() {
		return lastIdx > l.lastIndex()
	}
	return lastTerm >= l.lastTerm()""",
        expect="TestElectionRestriction",
        why="'Longest log wins' elects a leader missing committed entries, which it "
        "then overwrites. Leader Completeness is gone.",
    ),
    Mutation(
        name="log/truncates-entries-already-held",
        file="raft/log.go",
        old="""	case conflict == 0:""",
        new="""	case false:""",
        expect="TestMaybeAppendIgnoresEntriesAlreadyHeld",
        why="A duplicated AppendEntries truncates the log and discards entries a "
        "later message already delivered.",
    ),
    Mutation(
        name="log/commit-index-moves-backwards",
        file="raft/log.go",
        old="""	if i <= l.committed {
		return
	}""",
        new="""	if i == 0 {
		return
	}""",
        expect="TestCommitIndexNeverMovesBackwards",
        why="A stale or duplicated message retracts a commit that was already "
        "promised to a client.",
    ),
    Mutation(
        name="election/votes-twice-in-one-term",
        file="raft/election.go",
        old="""	case r.vote == None && r.lead == None:""",
        new="""	case true:""",
        expect="TestNodeVotesAtMostOncePerTerm",
        why="Two leaders in one term. Election Safety is gone, and with it every "
        "guarantee built on top.",
    ),
    Mutation(
        name="election/pre-vote-ignores-live-leader",
        file="raft/election.go",
        old="""		return r.lead == None || r.electionElapsed >= r.randomizedElectionTimeout""",
        new="""		return true""",
        expect="TestPreVoteIsRefusedWhileALeaderIsAlive",
        why="Pre-vote becomes decorative: a node returning from a partition still "
        "deposes a healthy leader.",
    ),
    Mutation(
        name="election/rejected-pre-vote-echoes-hypothetical-term",
        file="raft/election.go",
        old="""	if m.PreVote && granted {""",
        new="""	if m.PreVote {""",
        expect="TestRejectedPreVoteRepliesWithTheRespondersOwnTerm|TestPreVotePreventsDisruption",
        why="The refusal itself hands the candidate an inflated term, so pre-vote "
        "causes exactly the disruption it exists to prevent. This was a real bug.",
    ),
    Mutation(
        name="election/leader-ignores-a-lost-quorum",
        file="raft/raft.go",
        old="""		if !r.checkQuorum() {""",
        new="""		if !r.checkQuorum() && false {""",
        expect="TestLeaderWithoutAQuorumStepsDown",
        why="A partitioned leader leads for as long as the partition lasts, taking "
        "writes it can never commit and reporting itself ready to serve.",
    ),
    Mutation(
        name="election/leader-grants-a-pre-vote-against-itself",
        file="raft/raft.go",
        old="""		r.electionElapsed = 0
		if !r.checkQuorum() {""",
        new="""		if !r.checkQuorum() {""",
        expect="TestLongLivedLeaderRefusesAPreVote",
        why="Once a leader has been up longer than an election timeout it stops "
        "refusing pre-votes, so one follower with a bad link can depose it.",
    ),
    Mutation(
        name="election/timeout-not-randomized",
        file="raft/raft.go",
        old="""	r.randomizedElectionTimeout = r.cfg.ElectionTick + r.cfg.Rand.Intn(r.cfg.ElectionTick)""",
        new="""	r.randomizedElectionTimeout = r.cfg.ElectionTick""",
        expect="TestSplitVotesAlwaysResolve",
        why="Nodes campaign in lockstep, split the vote, and retry in lockstep. "
        "The cluster can fail to elect a leader indefinitely.",
    ),
    Mutation(
        name="replication/commits-on-quorum-without-current-term",
        file="raft/replication.go",
        old="""	if term != r.term {
		// Replicated to a majority, but from an earlier term. Not ours to
		// commit. See the reasoning above — this is the whole point.
		return false, nil
	}""",
        new="""	_ = term""",
        expect="TestCommitRuleRefusesEntriesFromEarlierTerms",
        why="Figure 8. An acknowledged write is silently overwritten by a later "
        "leader. The single most consequential mistake in a from-scratch Raft.",
    ),
    Mutation(
        name="replication/commit-counts-next-not-match",
        file="raft/replication.go",
        old="""			return p.Match""",
        new="""			return p.Next""",
        expect=".",
        why="Commits entries no follower has acknowledged, because Next is what the "
        "leader intends to send, not what arrived.",
    ),
    Mutation(
        name="replication/conflict-hint-ignored",
        file="raft/replication.go",
        old="""		if idx, found := r.lastIndexOfTerm(m.ConflictTerm); found {
			return idx + 1
		}
		return m.ConflictIndex""",
        new="""		return pr.Next - 1""",
        expect="TestConflictHintSkipsWholeTermsNotSingleIndexes",
        why="Repairing a divergent follower costs one round trip per entry instead "
        "of per term: 204 round trips instead of 6, measured.",
    ),
    Mutation(
        name="replication/append-bounded-by-count-only",
        file="raft/replication.go",
        old="""		entries = limitBytes(entries, r.maxBytesPerMessage())
""",
        new="",
        expect="TestAppendEntriesIsBoundedInBytes",
        why="A follower behind by a few large values is sent one message holding "
        "all of them. The transport refuses it for its size, refuses every retry "
        "the same way, and the follower never catches up.",
    ),
    Mutation(
        name="read/confirmed-without-a-quorum",
        file="raft/read.go",
        old="""		req.acks[from] = true
		if r.conf.HasQuorum(func(n NodeID) bool { return req.acks[n] }) {""",
        new="""		req.acks[from] = true
		if true {""",
        expect="TestReadIndexNeedsAMajorityNotJustOneReply|TestPartitionedLeaderCannotConfirmARead",
        why="A partitioned leader serves reads from a state machine that stopped "
        "advancing — stale data returned as current, with no error.",
    ),
    Mutation(
        name="read/served-before-a-current-term-entry-commits",
        file="raft/read.go",
        old="""	if !r.committedInCurrentTerm() {
		return ErrReadIndexUnavailable
	}""",
        new="""	if false {
		return ErrReadIndexUnavailable
	}""",
        expect="TestReadIndexWaitsForAnEntryFromTheCurrentTerm",
        why="A new leader's commit index understates what the cluster has "
        "committed, so the read can miss a write that already completed.",
    ),
    Mutation(
        name="session/retries-are-applied-twice",
        file="kvstore/kvstore.go",
        pkg="./kvstore/",
        old="""	if result, seen := s.checkSession(cmd.ClientID, cmd.Sequence); seen {""",
        new="""	if result, seen := s.checkSession(cmd.ClientID, cmd.Sequence); seen && false {""",
        expect="TestRetriedWriteIsAppliedOnce|TestRetriedDeleteReplaysItsOriginalAnswer",
        why="Raft applies at least once, so a retried write lands twice. The map "
        "still looks right; the client-visible history does not, and that is what "
        "a linearizability checker reads.",
    ),
    Mutation(
        name="session/concurrent-writes-share-one-sequence",
        file="kvserver/client.go",
        pkg="./kvserver/",
        old="""make(chan struct{}, 1)""",
        new="""make(chan struct{}, 64)""",
        expect="TestConcurrentWritesOnOneClientAreAllApplied",
        why="Two goroutines sharing a client race their sequence numbers to the log. "
        "The one that arrives second is refused, so an ordinary concurrent caller "
        "sees its writes fail for no reason it can act on.",
    ),
    Mutation(
        name="client/dead-endpoint-holds-an-operation-to-its-deadline",
        file="kvserver/client.go",
        pkg="./kvserver/",
        old="""	connectTimeout    = 500 * time.Millisecond""",
        new="""	connectTimeout    = 20 * time.Second""",
        expect="TestClientMovesOnFromAnEndpointThatNeverAnswers",
        why="A replaced pod's old address answers nothing. Clients spend every "
        "operation connecting to it while the rest of the cluster is serving.",
    ),
    Mutation(
        name="checker/lost-read-counts-as-not-found",
        file="chaos/check.go",
        pkg="./chaos/",
        old="""		if e.Input.Op == OpGet && !e.Completed() {""",
        new="""		if e.Input.Op == OpGet && !e.Completed() && false {""",
        expect="TestUnknownReadConstrainsNothing",
        why="A correct history is reported as a consistency violation, and others "
        "take the search from milliseconds to never finishing.",
    ),
    Mutation(
        name="session/overtaken-write-is-acknowledged",
        file="kvstore/session.go",
        pkg="./kvserver/",
        old="""		return Result{Stale: true}, true""",
        new="""		return prev.result, true""",
        expect="TestOvertakenWriteIsRefusedNotAcknowledged",
        why="A write that arrives after a later one from the same client is dropped "
        "and answered as a success. The client is told data is stored that is not.",
    ),
    Mutation(
        name="session/eviction-is-not-deterministic",
        file="kvstore/session.go",
        pkg="./kvstore/",
        old="""	slices.SortFunc(candidates, func(a, b candidate) int {
		if c := cmp.Compare(a.index, b.index); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})""",
        # Still sorts, so the package builds, but every pair compares equal: the
        # victims are whatever order ranging the map happened to produce.
        new="""	_ = cmp.Compare[uint64]
	slices.SortFunc(candidates, func(a, b candidate) int { return 0 })""",
        expect="TestSessionEvictionIsDeterministic",
        why="Nodes evict different sessions, so replicas diverge silently and only "
        "visibly much later.",
    ),
    Mutation(
        name="snapshot/stale-append-below-commit-is-scanned",
        file="raft/replication.go",
        old="""	if m.PrevLogIndex < r.log.committed {""",
        new="""	if false {""",
        expect="TestStaleAppendBelowCommitIndexIsAnswered",
        why="A delayed append arriving after compaction is scanned for conflicts "
        "it cannot verify, so an entry that is merely unknown is reported as "
        "conflicting and the node refuses it as a safety violation. Found by the "
        "simulator at seed 188.",
    ),
    Mutation(
        name="snapshot/rejection-rewinds-below-match",
        file="raft/replication.go",
        old="""	if next <= pr.Match {
		next = pr.Match + 1
	}""",
        new="""	_ = pr.Match""",
        expect="TestStaleRejectionCannotRewindBelowMatch",
        why="A delayed rejection makes the leader resend entries the follower has "
        "already confirmed, which the follower then refuses.",
    ),
    Mutation(
        name="snapshot/log-floor-confused-with-snapshot-boundary",
        file="storage/bolt.go",
        old="""	case upto <= s.floorIndex:""",
        new="""	case upto <= s.snapIndex:""",
        expect="TestCompactBelowTheSnapshotBoundaryStillWorks",
        why="Compact decides it has already run and silently does nothing, so the "
        "log grows for ever behind a snapshot that claimed to have shortened it.",
        pkg="./storage/",
    ),
    Mutation(
        name="snapshot/state-machine-not-restored-at-startup",
        file="node/node.go",
        old="""	if err := n.restoreFromDisk(); err != nil {
		return nil, err
	}""",
        new="""	_ = n.restoreFromDisk""",
        expect="TestNodeRestoresFromItsOwnSnapshot",
        why="A node restarting from a snapshot comes back holding only what the "
        "compacted log still has — a fraction of its state, silently.",
        pkg="./node/",
    ),
    Mutation(
        name="snapshot/records-configuration-in-force-not-at-boundary",
        file="raft/snapshot.go",
        old="""	if r.confIndex > applied {""",
        new="""	if false {""",
        expect="TestSnapshotRecordsTheConfigurationAtItsBoundary",
        why="A snapshot taken while a membership change is appended but not "
        "committed makes that change permanent: once the entry is truncated and "
        "the log compacted, the snapshot names a configuration nobody agreed to.",
    ),
    Mutation(
        name="snapshot/no-heartbeats-during-a-transfer",
        file="raft/raft.go",
        old="""	r.heartbeatPendingSnapshots()
""",
        new="",
        expect="TestSlowSnapshotDoesNotCostTheLeaderItsQuorum",
        why="A transfer slower than an election timeout costs the leader its quorum. "
        "The next leader starts the same transfer again, and it never finishes.",
    ),
    Mutation(
        name="snapshot/heartbeats-queue-behind-every-chunk",
        file="transport/grpc.go",
        pkg="./transport/",
        old="""				if i > 0 {
					if err""",
        new="""				if i < 0 {
					if err""",
        expect="TestHeartbeatsTravelBetweenSnapshotChunks",
        why="The core sends heartbeats during a transfer and the transport holds "
        "them until it ends, which is the same silence.",
    ),
    Mutation(
        name="snapshot/sessions-not-captured",
        file="kvstore/kvstore.go",
        pkg="./kvstore/",
        old="""	buf = encodeSessions(buf, s.sessions)
""",
        new="",
        expect="TestRestoredNodeRecognizesARetryTheOthersRecognize|"
        "TestRestoredSessionReplaysTheOriginalAnswer",
        why="A replica restored from a snapshot applies a retry every other replica "
        "recognizes as a duplicate. When the retry lands after a later write to "
        "the same key, replicas hold different values with an identical log.",
    ),
    Mutation(
        name="membership/change-applied-on-commit-not-append",
        file="raft/replication.go",
        old="""	if e.Type == EntryConfChange {
		if err := r.refreshConfiguration(); err != nil {
			return 0, err
		}
	}""",
        new="""	_ = e.Type""",
        expect="TestMembershipChangePassesThroughAJointConfiguration",
        why="Committing a change needs votes counted under the new configuration, "
        "so a node that waits for the commit votes under a configuration it is "
        "replacing and the change can never commit itself.",
    ),
    Mutation(
        name="membership/truncated-change-is-not-reverted",
        file="raft/replication.go",
        old="""		if e.Type == EntryConfChange || (r.confIndex > 0 && e.Index <= r.confIndex) {""",
        new="""		if e.Type == EntryConfChange {""",
        expect="TestTruncatingAConfChangeRevertsTheConfiguration",
        why="A change overwritten by a different leader leaves the node believing "
        "in a membership no log contains — and counting quorums against it.",
    ),
    Mutation(
        name="membership/two-changes-in-flight-at-once",
        file="raft/confchange.go",
        old="""	if r.confIndex > r.log.committed {
		return 0, ErrConfChangeInProgress
	}""",
        new="""	_ = r.confIndex""",
        expect="TestChangeIsRefusedWhileLeavingJointIsUncommitted",
        why="Two overlapping changes reintroduce exactly the ambiguity joint "
        "consensus removes: two configurations that can each elect a leader.",
    ),
    Mutation(
        name="membership/joint-quorum-needs-only-one-half",
        file="raft/config.go",
        old="""	if c.IsJoint() && !hasMajority(c.OldVoters, granted) {
		return false
	}""",
        new="""	_ = c.OldVoters""",
        expect="TestQuorumJointRequiresBothHalves|TestJointConfigurationForcesTheTwoHalvesToOverlap",
        why="The two halves stop being forced to overlap, so the old and new "
        "configurations can elect separate leaders at the same instant — the "
        "exact failure joint consensus exists to prevent.",
    ),
]


def run_tests(pattern: str, pkg: str = "./raft/") -> bool:
    """Return True if the test run passed."""
    return run_tests_reporting(pattern, pkg)[0]


def run_tests_reporting(pattern: str, pkg: str = "./raft/") -> tuple[bool, str]:
    """Run the tests and return whether they passed, plus what they printed.

    The output matters when the *baseline* fails. A bare "the suite is red"
    leaves the reader to reproduce it themselves, and the suite here is long
    enough that an intermittent failure can easily be green by the time they do
    — at which point the only evidence of what broke has been thrown away.
    """
    result = subprocess.run(
        ["go", "test", pkg, "-count=1", "-run", pattern],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    return result.returncode == 0, result.stdout + result.stderr


def did_not_build(output: str) -> bool:
    """Report whether a failing run failed because the code did not compile.

    By exit code alone, a mutation that breaks the build is indistinguishable
    from one a test caught. Counting it as caught is how a test that could not
    observe its own bug passed this gate: the mutation removed the only use of
    an import, the package stopped compiling, and the failure was credited to
    the test.
    """
    return "[build failed]" in output or "[setup failed]" in output


def failing_packages(output: str) -> list[str]:
    """Pull just the failures out of a `go test ./...` run, with their reasons.

    What a test reported is indented beneath its "--- FAIL" line. Without it, a
    failure in CI names a test and says nothing about what went wrong.
    """
    kept, in_failure = [], False
    for line in output.splitlines():
        if line.startswith(("FAIL", "---", "panic:")):
            in_failure = line.startswith("--- FAIL")
            kept.append(line)
        elif in_failure and line.startswith((" ", "\t")):
            kept.append(line)
        else:
            in_failure = False
    return kept


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="list mutations, run nothing")
    parser.add_argument("-k", metavar="SUBSTR", help="only mutations whose name contains SUBSTR")
    args = parser.parse_args()

    selected = [m for m in MUTATIONS if not args.k or args.k in m.name]
    if not selected:
        print(f"no mutation matches {args.k!r}", file=sys.stderr)
        return 2

    if args.list:
        for m in selected:
            print(f"{m.name}\n    {m.file} -> {m.expect}\n    {DIM}{m.why}{RESET}\n")
        return 0

    # Mutations are listed grouped by area; keep that order in the report.
    selected.sort(key=lambda m: m.name)

    # Confirm the suite is green first, or every result below is meaningless.
    passed, output = run_tests_reporting(".", "./...")
    if not passed:
        print(f"{RED}the test suite fails before any mutation; fix that first{RESET}")
        for line in failing_packages(output) or output.splitlines()[-20:]:
            print(f"  {line}")
        return 2

    # A pattern that matches no test makes `go test` exit 0, which would report
    # the mutation as surviving for a reason that has nothing to do with the
    # code. Check up front that every expectation actually names a test.
    for m in selected:
        listed = subprocess.run(
            ["go", "test", m.pkg, "-run", m.expect, "-list", m.expect],
            cwd=ROOT, capture_output=True, text=True,
        )
        if not any(line.startswith("Test") for line in listed.stdout.splitlines()):
            print(f"{RED}{m.name}: no test in {m.pkg} matches {m.expect!r}{RESET}")
            return 2

    caught, survived = 0, []
    area = None
    for m in selected:
        if (this_area := m.name.split("/", 1)[0]) != area:
            area = this_area
            print(f"{DIM}{area}{RESET}")
        path = ROOT / m.file
        original = path.read_text(encoding="utf-8")

        if m.old not in original:
            print(f"  {YELLOW}SKIP{RESET}      {m.name}\n            pattern no longer present in {m.file}")
            survived.append(m.name + " (stale pattern)")
            continue

        path.write_text(original.replace(m.old, m.new, 1), encoding="utf-8")
        try:
            passed, output = run_tests_reporting(m.expect, m.pkg)
        finally:
            path.write_text(original, encoding="utf-8")

        if not passed and did_not_build(output):
            print(f"  {RED}BROKEN{RESET}    {m.name}")
            print("            the mutated code does not compile, so no test ran")
            survived.append(m.name + " (does not compile)")
        elif passed:
            print(f"  {RED}SURVIVED{RESET}  {m.name}")
            print(f"            {m.expect} still passes with the bug present")
            survived.append(m.name)
        else:
            print(f"  {GREEN}caught{RESET}    {m.name}")
            caught += 1

    print()
    print(f"{caught}/{len(selected)} mutations caught")
    if survived:
        print(f"{RED}survived:{RESET}")
        for name in survived:
            print(f"  - {name}")
        print("\nA surviving mutation means the test named after it cannot detect")
        print("the bug it is named after. Strengthen the test, do not delete it.")
        print("A mutation that does not compile proves nothing either way: rewrite")
        print("it so that it builds.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
