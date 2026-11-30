package kvstore_test

import (
	"fmt"
	"testing"

	"github.com/sAchin-680/raftkv/kvstore"
	"github.com/sAchin-680/raftkv/raft"
)

// BenchmarkSnapshot measures serializing the state machine, which the driver
// does on its run goroutine. Nothing else runs on that goroutine meanwhile —
// no ticks, no heartbeats — so this is the stall a snapshot imposes, and it
// has to stay well under an election timeout.
func BenchmarkSnapshot(b *testing.B) {
	for _, keys := range []int{10_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			s := kvstore.New()
			value := make([]byte, 100)
			for i := range keys {
				cmd, err := kvstore.SessionSetCommand(uint64(i%4096+1), uint64(i+1),
					[]byte(fmt.Sprintf("key-%08d", i)), value)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := s.Apply(raft.LogEntry{Index: raft.Index(i + 1), Term: 1, Command: cmd}); err != nil {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			var size int
			for range b.N {
				data, err := s.Snapshot()
				if err != nil {
					b.Fatal(err)
				}
				size = len(data)
			}
			b.ReportMetric(float64(size)/(1<<20), "MiB")
		})
	}
}
