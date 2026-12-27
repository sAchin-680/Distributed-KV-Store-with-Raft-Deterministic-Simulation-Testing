package kvserver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	kvpb "github.com/sAchin-680/raftkv/proto/kvpb"
)

// Client talks to a cluster, not to a node.
//
// Two things it handles that a raw gRPC stub would not.
//
// It follows leadership. A write sent to a follower is refused with a hint
// about who leads, and the client retries there rather than surfacing an error
// the caller can do nothing useful with. Leadership moves on its own schedule;
// a client that treats "not the leader" as a failure is broken by an ordinary
// election.
//
// And it carries a session. Every write gets a sequence number from a counter
// that only moves forward, and a retry reuses the number of the attempt it is
// retrying. That is what makes a retry safe: Raft applies a command at least
// once, so without it a retried write can be applied twice, and a history with
// a duplicated write is not linearizable even though the map looks fine.
//
// A Client is safe for concurrent use. Writes on a registered client go out one
// at a time, because a session is a single sequence: the cluster remembers only
// the last write it applied for each client, so a write overtaken by a later one
// could never be applied. Callers that want writes in parallel should use a
// Client each. Reads, and writes without a session, are not serialized.
type Client struct {
	endpoints []string

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
	// leader is the endpoint that answered last, tried first next time.
	leader string

	clientID atomic.Uint64
	sequence atomic.Uint64

	// writing is held by the one session write in flight. A channel rather than
	// a mutex, so a caller waiting its turn still honours its context.
	writing chan struct{}

	// MaxAttempts bounds redirects and retries for one call.
	MaxAttempts int

	// RetryDelay paces a full sweep of the cluster that found no leader.
	//
	// Usually that means an election is in progress, which resolves within an
	// election timeout — so this only needs to be short enough not to add
	// noticeable latency, and long enough not to spin.
	RetryDelay time.Duration
}

// defaultRetryDelay is well under a typical election timeout, so a client that
// arrives mid-election waits for the outcome rather than hammering.
const defaultRetryDelay = 50 * time.Millisecond

// connectTimeout bounds one attempt to reach an endpoint, and maxConnectBackoff
// the wait before the next.
//
// A replaced pod leaves its old address answering nothing at all, so a dial to
// it neither succeeds nor fails. gRPC gives up after 20 seconds by default, far
// longer than an operation is given, and every operation would spend its whole
// deadline there while the rest of the cluster was up. The bound covers
// connecting only: a request already sent keeps the caller's own deadline.
const (
	connectTimeout    = 500 * time.Millisecond
	maxConnectBackoff = time.Second
)

// NewClient connects lazily to the given client-API endpoints.
func NewClient(endpoints ...string) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("kvserver: at least one endpoint is required")
	}
	return &Client{
		endpoints:   endpoints,
		conns:       make(map[string]*grpc.ClientConn, len(endpoints)),
		writing:     make(chan struct{}, 1),
		MaxAttempts: 2*len(endpoints) + 2,
		RetryDelay:  defaultRetryDelay,
	}, nil
}

// Close releases every connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, conn := range c.conns {
		_ = conn.Close()
		delete(c.conns, addr)
	}
	return nil
}

func (c *Client) connect(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2,
				MaxDelay: maxConnectBackoff,
			},
			MinConnectTimeout: connectTimeout,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessageSize)),
	)
	if err != nil {
		return nil, fmt.Errorf("kvserver: connecting to %s: %w", addr, err)
	}
	c.conns[addr] = conn
	return conn, nil
}

// order returns endpoints with the last known leader first.
func (c *Client) order() []string {
	c.mu.Lock()
	leader := c.leader
	c.mu.Unlock()

	if leader == "" {
		return c.endpoints
	}
	out := make([]string, 0, len(c.endpoints))
	out = append(out, leader)
	for _, e := range c.endpoints {
		if e != leader {
			out = append(out, e)
		}
	}
	return out
}

func (c *Client) rememberLeader(addr string) {
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

// Register obtains a client id, enabling deduplication of retried writes.
//
// Optional. Without it writes still work, but a retry that the network made
// look like a failure can be applied twice.
func (c *Client) Register(ctx context.Context) (uint64, error) {
	var id uint64
	err := c.call(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		resp, err := kvpb.NewKVClient(conn).Register(ctx, &kvpb.RegisterRequest{})
		if err != nil {
			return err
		}
		id = resp.GetClientId()
		return nil
	})
	if err != nil {
		return 0, err
	}
	c.clientID.Store(id)
	return id, nil
}

// beginWrite returns the session for one logical request, and a function to call
// once that request is finished. Called once per operation, not once per
// attempt: every retry of the same operation must carry the same sequence
// number, or it is a different request as far as the state machine is concerned
// and gets applied again.
//
// It waits for any earlier session write to finish before taking a number, so
// sequence numbers reach the log in the order they were issued.
func (c *Client) beginWrite(ctx context.Context) (*kvpb.Session, func(), error) {
	id := c.clientID.Load()
	if id == 0 {
		return nil, func() {}, nil
	}
	select {
	case c.writing <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	done := func() { <-c.writing }
	return &kvpb.Session{ClientId: id, SequenceNum: c.sequence.Add(1)}, done, nil
}

// Set writes a key.
func (c *Client) Set(ctx context.Context, key, value []byte) (uint64, error) {
	session, done, err := c.beginWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer done()

	var index uint64
	err = c.call(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		resp, err := kvpb.NewKVClient(conn).Set(ctx, &kvpb.SetRequest{
			Session: session, Key: key, Value: value,
		})
		if err != nil {
			return err
		}
		index = resp.GetIndex()
		return nil
	})
	return index, err
}

// Delete removes a key, reporting whether it was there.
func (c *Client) Delete(ctx context.Context, key []byte) (bool, error) {
	session, done, err := c.beginWrite(ctx)
	if err != nil {
		return false, err
	}
	defer done()

	var existed bool
	err = c.call(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		resp, err := kvpb.NewKVClient(conn).Delete(ctx, &kvpb.DeleteRequest{
			Session: session, Key: key,
		})
		if err != nil {
			return err
		}
		existed = resp.GetExisted()
		return nil
	})
	return existed, err
}

// Get reads a key linearizably.
func (c *Client) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	return c.get(ctx, key, kvpb.ReadConsistency_READ_CONSISTENCY_LINEARIZABLE)
}

// GetStale reads whatever the contacted node has applied, without confirming
// leadership. Fast, and may return a value that is arbitrarily out of date.
func (c *Client) GetStale(ctx context.Context, key []byte) ([]byte, bool, error) {
	return c.get(ctx, key, kvpb.ReadConsistency_READ_CONSISTENCY_STALE)
}

func (c *Client) get(ctx context.Context, key []byte, level kvpb.ReadConsistency) ([]byte, bool, error) {
	var (
		value []byte
		found bool
	)
	err := c.call(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		resp, err := kvpb.NewKVClient(conn).Get(ctx, &kvpb.GetRequest{
			Key: key, Consistency: level,
		})
		if err != nil {
			return err
		}
		value, found = resp.GetValue(), resp.GetFound()
		return nil
	})
	return value, found, err
}

// ChangeMembership moves the cluster to a new set of voters, returning once the
// whole transition has completed rather than once it was accepted.
func (c *Client) ChangeMembership(ctx context.Context, voters []uint64) (*kvpb.ChangeMembershipResponse, error) {
	var resp *kvpb.ChangeMembershipResponse
	err := c.call(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		out, err := kvpb.NewClusterClient(conn).ChangeMembership(ctx,
			&kvpb.ChangeMembershipRequest{Voters: voters})
		if err != nil {
			return err
		}
		resp = out
		return nil
	})
	return resp, err
}

// Status reads one node's view of the cluster, without redirecting: the point
// of asking a particular node is to hear what that node believes.
func (c *Client) Status(ctx context.Context, endpoint string) (*kvpb.StatusResponse, error) {
	conn, err := c.connect(endpoint)
	if err != nil {
		return nil, err
	}
	return kvpb.NewClusterClient(conn).Status(ctx, &kvpb.StatusRequest{})
}

// Endpoints returns the configured endpoints.
func (c *Client) Endpoints() []string { return c.endpoints }

// call runs fn against endpoints until one answers, following leader hints.
func (c *Client) call(ctx context.Context, fn func(context.Context, *grpc.ClientConn) error) error {
	var lastErr error

	for attempt := 0; attempt < c.MaxAttempts; attempt++ {
		for _, addr := range c.order() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			conn, err := c.connect(addr)
			if err != nil {
				lastErr = err
				continue
			}

			err = fn(ctx, conn)
			if err == nil {
				c.rememberLeader(addr)
				return nil
			}
			lastErr = err

			if !retryable(err) {
				return err
			}
		}

		// Every endpoint refused. Usually an election is in progress, which
		// resolves within an election timeout.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.RetryDelay):
		}
	}
	return fmt.Errorf("kvserver: no endpoint answered after %d attempts: %w",
		c.MaxAttempts, lastErr)
}

// retryable reports whether another endpoint is worth trying.
func retryable(err error) bool {
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch s.Code() {
	case codes.FailedPrecondition:
		// "Not the leader" — the canonical redirect.
		return true
	case codes.Unavailable:
		// The node is down, shutting down, or lost leadership mid-write.
		return true
	default:
		// InvalidArgument, DeadlineExceeded and the rest are the caller's
		// problem, and trying a different node would only repeat them.
		return false
	}
}

// LeaderHint extracts the redirect from a NotLeader error, if there is one.
func LeaderHint(err error) (*kvpb.NotLeaderError, bool) {
	s, ok := status.FromError(err)
	if !ok {
		return nil, false
	}
	for _, d := range s.Details() {
		if hint, ok := d.(*kvpb.NotLeaderError); ok {
			return hint, true
		}
	}
	return nil, false
}
