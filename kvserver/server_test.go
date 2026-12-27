package kvserver_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/sAchin-680/raftkv/kvserver"
	"github.com/sAchin-680/raftkv/kvstore"
	"github.com/sAchin-680/raftkv/node"
	kvpb "github.com/sAchin-680/raftkv/proto/kvpb"
	"github.com/sAchin-680/raftkv/raft"
	"github.com/sAchin-680/raftkv/transport"
)

// singleNode runs a one-node cluster with its client API, and returns a client
// for it.
func singleNode(t *testing.T) *kvserver.Client {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	tr, err := transport.NewGRPC(transport.GRPCConfig{ID: 1, Listen: "127.0.0.1:0", Logger: logger})
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	store := kvstore.New()
	n, err := node.Start(node.Config{
		ID: 1, Storage: raft.NewMemoryStorage(), Transport: tr, StateMachine: store,
		TickInterval: 5 * time.Millisecond, Logger: logger,
	})
	if err != nil {
		t.Fatalf("node: %v", err)
	}
	t.Cleanup(n.Stop)

	srv, err := kvserver.Serve(kvserver.Config{Node: n, Store: store, Listen: "127.0.0.1:0", Logger: logger})
	if err != nil {
		t.Fatalf("kvserver: %v", err)
	}
	t.Cleanup(srv.Stop)

	client, err := kvserver.NewClient(srv.Addr())
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// A value the store accepts must also get through the client API, both ways.
//
// gRPC's default message limit is 4 MiB and the store takes values up to 16
// MiB. At the default, a write the store would accept was refused before it
// reached the store, and the error said nothing about why.
func TestValueLargerThanTheDefaultMessageLimitRoundTrips(t *testing.T) {
	client := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	value := bytes.Repeat([]byte("v"), 6<<20)
	if _, err := client.Set(ctx, []byte("big"), value); err != nil {
		t.Fatalf("Set of a %d-byte value: %v", len(value), err)
	}

	got, found, err := client.Get(ctx, []byte("big"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found || !bytes.Equal(got, value) {
		t.Fatalf("Get returned %d bytes (found=%v), want the %d written", len(got), found, len(value))
	}
}

// Several goroutines sharing one client must not lose writes.
//
// The state machine remembers only the last sequence number per client, so two
// writes in flight at once could be applied in either order, and the one that
// lost the race was dropped as a duplicate and acknowledged anyway.
func TestConcurrentWritesOnOneClientAreAllApplied(t *testing.T) {
	client := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := client.Register(ctx); err != nil {
		t.Fatalf("Register: %v", err)
	}

	const writers, each = 8, 50
	key := func(w, i int) []byte { return fmt.Appendf(nil, "w%d-%d", w, i) }

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				if _, err := client.Set(ctx, key(w, i), []byte("v")); err != nil {
					t.Errorf("Set %s: %v", key(w, i), err)
				}
			}
		}()
	}
	wg.Wait()

	missing := 0
	for w := range writers {
		for i := range each {
			if _, found, err := client.Get(ctx, key(w, i)); err != nil {
				t.Fatalf("Get %s: %v", key(w, i), err)
			} else if !found {
				missing++
			}
		}
	}
	if missing > 0 {
		t.Errorf("%d of %d acknowledged writes are missing", missing, writers*each)
	}
}

// A caller that talks to the API directly can still send sequence numbers out of
// order. The overtaken write is not applied, so it must not be acknowledged.
func TestOvertakenWriteIsRefusedNotAcknowledged(t *testing.T) {
	client := singleNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id, err := client.Register(ctx)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	conn, err := grpc.NewClient(client.Endpoints()[0],
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	defer func() { _ = conn.Close() }()
	kv := kvpb.NewKVClient(conn)

	set := func(seq uint64, key string) error {
		_, err := kv.Set(ctx, &kvpb.SetRequest{
			Session: &kvpb.Session{ClientId: id, SequenceNum: seq},
			Key:     []byte(key), Value: []byte("v"),
		})
		return err
	}
	// The client retries until the node has elected itself; the raw calls below
	// do not, so this one has to come first.
	if _, err := client.Set(ctx, []byte("ready"), []byte("v")); err != nil {
		t.Fatalf("waiting for a leader: %v", err)
	}
	if err := set(5, "later"); err != nil {
		t.Fatalf("write 5: %v", err)
	}
	if err := set(5, "later"); err != nil {
		t.Errorf("retrying write 5: %v, want its original answer", err)
	}
	if err := set(4, "overtaken"); status.Code(err) != codes.Aborted {
		t.Errorf("write 4 after write 5 returned %v, want Aborted", err)
	}
	if _, found, err := client.Get(ctx, []byte("overtaken")); err != nil || found {
		t.Errorf("overtaken write: found=%v err=%v, want it absent", found, err)
	}
}

// A replaced pod leaves its old address answering nothing, and a client that
// waits for that connection to fail by itself spends every operation on it.
func TestClientMovesOnFromAnEndpointThatNeverAnswers(t *testing.T) {
	// Accepts connections and then says nothing, so a dial neither completes
	// nor fails.
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	defer func() { _ = silent.Close() }()

	client, err := kvserver.NewClient(silent.Addr().String(), singleNode(t).Endpoints()[0])
	if err != nil {
		t.Fatalf("creating a client: %v", err)
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.Set(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("write with one of two endpoints silent: %v", err)
	}
}
