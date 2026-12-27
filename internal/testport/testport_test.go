package testport

import (
	"net"
	"strconv"
	"testing"
)

// Linux starts handing out ports by itself here; macOS starts higher.
const lowestEphemeral = 32768

func TestReservedPortsAreDistinctAndNeverEphemeral(t *testing.T) {
	seen := make(map[string]bool)
	for _, addr := range Reserve(t, 20) {
		if seen[addr] {
			t.Errorf("%s was handed out twice", addr)
		}
		seen[addr] = true

		_, p, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("splitting %q: %v", addr, err)
		}
		if port, err := strconv.Atoi(p); err != nil || port >= lowestEphemeral {
			t.Errorf("port %s is one the kernel may hand to someone else", p)
		}
	}
}

func TestPortsInUseAreSkipped(t *testing.T) {
	// More calls than the block has ports, so it wraps back round to this one.
	held := Reserve(t, 1)[0]
	l, err := net.Listen("tcp", held)
	if err != nil {
		t.Fatalf("binding a reserved port: %v", err)
	}
	defer func() { _ = l.Close() }()

	for range blockSize {
		if got := Reserve(t, 1)[0]; got == held {
			t.Fatalf("%s was handed out while in use", held)
		}
	}
}

func TestABlockIsClaimedOnce(t *testing.T) {
	Reserve(t, 1)
	l, other := claim()
	if l == nil {
		t.Fatal("no second block available")
	}
	defer func() { _ = l.Close() }()
	if other == base {
		t.Errorf("block %d was claimed twice", base)
	}
}
