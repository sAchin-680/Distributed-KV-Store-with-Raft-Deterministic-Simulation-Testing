package kvserver_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/sAchin-680/raftkv/kvserver"
	"github.com/sAchin-680/raftkv/kvstore"
	"github.com/sAchin-680/raftkv/node"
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
