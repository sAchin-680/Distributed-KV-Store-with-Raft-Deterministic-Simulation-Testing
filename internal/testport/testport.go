// Package testport hands tests loopback addresses that stay free until they are
// used.
//
// A cluster test has to know every node's address before any node starts, so it
// cannot let each one bind to port 0. Asking the kernel for a free port, closing
// it and binding it again later leaves a gap in which the kernel can give the
// same port to anyone else: another test package, or the source port of an
// outgoing connection. The test then fails with "address already in use" before
// it has tested anything.
package testport

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
)

// The range sits below the ephemeral ports of Linux (32768 and up) and macOS
// (49152 and up), so the kernel never picks from it unasked.
const (
	firstPort = 20000
	blockSize = 100
	blocks    = 100
)

// A block belongs to one process at a time. Its first port is held open for as
// long as the process lives, which keeps other test packages out of the rest.
var (
	mu     sync.Mutex
	marker net.Listener
	base   int
	next   int
)

// Reserve returns n distinct loopback addresses with nothing listening on them.
func Reserve(t testing.TB, n int) []string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()

	if marker == nil {
		marker, base = claim()
		if marker == nil {
			t.Fatal("testport: every block of test ports is taken")
		}
	}

	addrs := make([]string, 0, n)
	// Once round the block at most, so no address is returned twice.
	for tried := 0; len(addrs) < n && tried < blockSize-1; tried++ {
		addr := address(base + 1 + next)
		next = (next + 1) % (blockSize - 1)

		// Something outside the tests may be using a fixed port in the range.
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		_ = l.Close()
		addrs = append(addrs, addr)
	}
	if len(addrs) < n {
		t.Fatalf("testport: only %d of %d ports free in the block at %d", len(addrs), n, base)
	}
	return addrs
}

// claim takes the first free block, starting from a random one so that packages
// starting together rarely try the same marker.
func claim() (net.Listener, int) {
	start := rand.IntN(blocks)
	for i := range blocks {
		first := firstPort + (start+i)%blocks*blockSize
		if l, err := net.Listen("tcp", address(first)); err == nil {
			return l, first
		}
	}
	return nil, 0
}

func address(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }
