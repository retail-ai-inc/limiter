package client

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/protocol"
)

func TestEmptyMembershipRetiresWorkers(t *testing.T) {
	_, s := startServer(t, 100, 10)
	n, _ := discovery.Endpoint(s.URL)
	nodes := []discovery.Node{n}
	p := &changingProvider{}
	p.current.Store(&nodes)
	c := newTestClient(t, configFor(s.URL), WithProvider(p))
	if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
		t.Fatal(d, err)
	}
	c.mu.RLock()
	old := c.workers[n]
	c.mu.RUnlock()
	empty := []discovery.Node{}
	p.current.Store(&empty)
	if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != LocalFallback {
		t.Fatal(d, err)
	}
	c.mu.RLock()
	count := len(c.workers)
	c.mu.RUnlock()
	if count != 0 || old.ctx.Err() == nil {
		t.Fatal("empty membership retained a removed owner", count)
	}
	until := time.Now().Add(time.Second)
	for time.Now().Before(until) {
		old.pool.mu.Lock()
		closed := old.pool.closed
		old.pool.mu.Unlock()
		if closed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("removed owner's sockets remained open")
}

func TestStaleSnapshotDoesNotRetireCurrentWorker(t *testing.T) {
	_, s0 := startServer(t, 100, 10)
	_, s1 := startServer(t, 100, 10)
	n0, _ := discovery.Endpoint(s0.URL)
	n1, _ := discovery.Endpoint(s1.URL)
	oldNodes, newNodes := []discovery.Node{n0}, []discovery.Node{n1}
	p := &changingProvider{}
	p.current.Store(&oldNodes)
	c := newTestClient(t, configFor(s0.URL), WithProvider(p))
	if _, err := c.getWorker(n0, oldNodes); err != nil {
		t.Fatal(err)
	}
	p.current.Store(&newNodes)
	current, err := c.getWorker(n1, newNodes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.getWorker(n0, oldNodes); !errors.Is(err, ErrUnavailable) {
		t.Fatal("stale call revived a removed owner", err)
	}
	c.mu.RLock()
	got := c.workers[n1]
	count := len(c.workers)
	c.mu.RUnlock()
	if got != current || count != 1 || current.ctx.Err() != nil {
		t.Fatal("stale snapshot retired the current owner")
	}
}

type slowProvider struct{ nodes []discovery.Node }

func (p *slowProvider) Snapshot() []discovery.Node { time.Sleep(20 * time.Millisecond); return p.nodes }
func (p *slowProvider) Close() error               { return nil }

func TestDiscoveryTimeIsPartOfDecisionBudget(t *testing.T) {
	h, s := startServer(t, 100, 10)
	n, _ := discovery.Endpoint(s.URL)
	c := newTestClient(t, configFor(s.URL), WithProvider(&slowProvider{nodes: []discovery.Node{n}}), WithRequestTimeout(5*time.Millisecond))
	d, err := c.Allow(context.Background(), "a")
	if err != nil || d.Source != LocalFallback {
		t.Fatal("SDK reset the budget after discovery", d, err)
	}
	if h.Stats().Batches != 0 {
		t.Fatal("expired call consumed remote tokens")
	}
}

func TestCancellationWinsAfterResultHandoff(t *testing.T) {
	// Keep the receiving Allow goroutine asleep until send and cancellation have
	// both completed, reproducing cancellation after a result select is committed.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	for _, closeClient := range []bool{false, true} {
		name := "caller"
		want := error(context.Canceled)
		if closeClient {
			name = "client"
			want = ErrClosed
		}
		t.Run(name, func(t *testing.T) {
			c := newTestClient(t, configFor("limiter.test:9090"))
			nodes := c.provider.Snapshot()
			node := nodes[0]
			w := newWorker(c, node)
			defer w.cancel()
			c.nodes = nodes
			c.workers[node] = w
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				r := <-w.queue
				r.result <- result{decision: protocol.Decision{ClientID: "a", Allowed: true}}
				if closeClient {
					c.cancel()
				} else {
					cancel()
				}
				close(done)
			}()
			d, err := c.Allow(ctx, "a")
			<-done
			if !errors.Is(err, want) {
				t.Fatal("successful reply ignored cancellation", d, err)
			}
			if c.Stats() != (Stats{}) {
				t.Fatal("canceled reply was counted", c.Stats())
			}
		})
	}
}

func TestSequentialChecksReuseOneConnection(t *testing.T) {
	h, s := startServer(t, 100, 100)
	c := newTestClient(t, configFor(s.URL), WithBatchWait(0))
	for range 16 {
		if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
			t.Fatal(d, err)
		}
	}
	if got := h.Stats().Connections; got != 1 {
		t.Fatalf("sequential traffic opened %d connections, want 1", got)
	}
}

type rebuildingProvider struct {
	nodes []discovery.Node
	calls atomic.Uint64
}

func (p *rebuildingProvider) Snapshot() []discovery.Node {
	nodes := slices.Clone(p.nodes)
	if p.calls.Add(1)%2 != 0 {
		slices.Reverse(nodes)
	}
	return nodes
}
func (p *rebuildingProvider) Close() error { return nil }
func TestRebuiltSnapshotsDoNotCauseFallback(t *testing.T) {
	_, s0 := startServer(t, 100, 100)
	_, s1 := startServer(t, 100, 100)
	n0, _ := discovery.Endpoint(s0.URL)
	n1, _ := discovery.Endpoint(s1.URL)
	p := &rebuildingProvider{nodes: []discovery.Node{n0, n1}}
	c := newTestClient(t, configFor(s0.URL), WithProvider(p), WithBatchWait(0))
	for range 16 {
		if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
			t.Fatal(d, err)
		}
	}
}

func TestBatchUsesOriginalDecisionDeadline(t *testing.T) {
	var got time.Time
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		got, _ = ctx.Deadline()
		return nil, net.ErrClosed
	}
	c := newTestClient(t, configFor("limiter.test:9090"), WithRequestTimeout(time.Minute), WithDialContext(dial))
	nodes := c.provider.Snapshot()
	w := newWorker(c, nodes[0])
	defer w.cancel()
	defer w.pool.close()
	want := time.Now().Add(5 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), want)
	defer cancel()
	w.send([]*pending{{ctx: ctx, id: "a", result: make(chan result, 1)}})
	if !got.Equal(want) {
		t.Fatalf("batch extended deadline: got %v, want %v", got, want)
	}
}

func TestClosedFallbackReturnsClientClosedError(t *testing.T) {
	empty := []discovery.Node{}
	p := &changingProvider{}
	p.current.Store(&empty)
	c := newTestClient(t, configFor("limiter.test:9090"), WithProvider(p))
	// Reproduce the store-close side of a concurrent fallback/shutdown race.
	if err := c.fallback.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Allow(context.Background(), "a"); !errors.Is(err, ErrClosed) {
		t.Fatal("leaked internal store-close error", err)
	}
	if c.Stats() != (Stats{}) {
		t.Fatal("shutdown counted as an operational error", c.Stats())
	}
}
