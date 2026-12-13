package client

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/internal/server"
	"github.com/retail-ai-inc/limiter/internal/testtcp"
	"github.com/retail-ai-inc/limiter/protocol"
)

func configFor(targets ...string) Config {
	c := Config{Rate: 0.001, Burst: 5, Discovery: discovery.Config{Type: "static", Targets: targets}}
	c.LocalFallback.MaxPossibleReplicas = 20
	return c
}
func newTestClient(t *testing.T, cfg Config, opts ...Option) *Client {
	t.Helper()
	opts = append([]Option{WithRequestTimeout(time.Second), WithDialContext(testtcp.DialContext)}, opts...)
	c, err := New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func startServer(t testing.TB, rate float64, burst int) (*server.Server, *testtcp.Server) {
	t.Helper()
	h, err := server.New(server.Config{Rate: rate, Burst: burst})
	if err != nil {
		t.Fatal(err)
	}
	s := testtcp.NewServer(h.Serve)
	t.Cleanup(func() { s.Close(); _ = h.Close() })
	return h, s
}
func TestFleetSharesOneTenantBucket(t *testing.T) {
	h0, s0 := startServer(t, 0.001, 5)
	h1, s1 := startServer(t, 0.001, 5)
	clients := []*Client{newTestClient(t, configFor(s0.URL, s1.URL)), newTestClient(t, configFor(s0.URL, s1.URL)), newTestClient(t, configFor(s0.URL, s1.URL))}
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := range 120 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, e := clients[i%3].Allow(context.Background(), "tenant-a")
			if e != nil {
				t.Error(e)
				return
			}
			if d.Source != Remote {
				t.Error("unexpected fallback")
			}
			if d.Allowed {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 5 {
		t.Fatalf("fleet admitted %d, want 5", accepted.Load())
	}
	if h0.Stats().Batches != 0 && h1.Stats().Batches != 0 {
		t.Fatal("same tenant reached multiple owners")
	}
	for _, c := range clients {
		if c.Stats().LocalDecisions != 0 {
			t.Fatal("quota rejection used fallback")
		}
	}
}
func statusPeer(t *testing.T, status byte) *testtcp.Server {
	t.Helper()
	s := testtcp.NewHandler(func(c net.Conn) {
		for {
			f, err := protocol.ReadFrame(c)
			if err != nil {
				return
			}
			if protocol.WriteFrame(c, f.Operation|0x80, []byte{status}) != nil {
				return
			}
		}
	})
	t.Cleanup(s.Close)
	return s
}
func TestUnavailableFallbackPersistsAndClose(t *testing.T) {
	s := statusPeer(t, protocol.StatusUnavailable)
	c := newTestClient(t, configFor(s.URL))
	for i := range 10 {
		d, e := c.Allow(context.Background(), "a")
		if e != nil || d.Source != LocalFallback || d.Allowed != (i == 0) {
			t.Fatalf("%d: %v %v", i, d, e)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := c.Allow(ctx, "other"); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if d, e := c.Allow(context.Background(), "other"); e != nil || !d.Allowed {
		t.Fatal("cancellation consumed fallback", d, e)
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Close() }()
	}
	wg.Wait()
	if _, e := c.Allow(context.Background(), "a"); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
func TestMalformedAndRejectedRequestsDoNotFallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
		want    error
	}{
		{"empty", nil, ErrProtocol}, {"missing", []byte{0, 0, 1}, ErrProtocol}, {"rejected", []byte{1}, ErrRejectedRequest}, {"unknown-status", []byte{99}, ErrProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testtcp.NewHandler(func(c net.Conn) {
				f, err := protocol.ReadFrame(c)
				if err == nil {
					_ = protocol.WriteFrame(c, f.Operation|0x80, tc.payload)
				}
			})
			defer s.Close()
			c := newTestClient(t, configFor(s.URL))
			if _, e := c.Allow(context.Background(), "a"); !errors.Is(e, tc.want) {
				t.Fatal(e)
			}
			if c.Stats().LocalDecisions != 0 {
				t.Fatal("protocol error used fallback")
			}
		})
	}
}
func TestTimeoutFallbackAndRecovery(t *testing.T) {
	var healthy atomic.Bool
	var checks atomic.Int64
	s := testtcp.NewHandler(func(c net.Conn) {
		for {
			f, err := protocol.ReadFrame(c)
			if err != nil {
				return
			}
			if f.Operation == protocol.OpPing {
				status := protocol.StatusUnavailable
				if healthy.Load() {
					status = 0
				}
				if protocol.WriteFrame(c, protocol.OpPingReply, []byte{status}) != nil {
					return
				}
				continue
			}
			checks.Add(1)
			if !healthy.Load() {
				time.Sleep(80 * time.Millisecond)
				return
			}
			req, err := protocol.DecodeChecks(f.Payload)
			if err != nil {
				return
			}
			ds := make([]protocol.Decision, len(req.Checks))
			for i, v := range req.Checks {
				ds[i] = protocol.Decision{ClientID: v.ClientID, Allowed: true}
			}
			b, _ := protocol.EncodeDecisions(ds)
			if protocol.WriteFrame(c, protocol.OpCheckReply, b) != nil {
				return
			}
		}
	})
	defer s.Close()
	c := newTestClient(t, configFor(s.URL), WithRequestTimeout(15*time.Millisecond))
	for range 5 {
		d, e := c.Allow(context.Background(), "a")
		if e != nil || d.Source != LocalFallback {
			t.Fatal(d, e)
		}
	}
	time.Sleep(100 * time.Millisecond)
	before := checks.Load()
	for range 10 {
		_, _ = c.Allow(context.Background(), "a")
	}
	if checks.Load() != before {
		t.Fatal("open circuit kept calling owner")
	}
	healthy.Store(true)
	until := time.Now().Add(3 * time.Second)
	for time.Now().Before(until) {
		d, e := c.Allow(context.Background(), "a")
		if e == nil && d.Source == Remote {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("circuit did not recover")
}
func TestFallbackCapacityAndConfig(t *testing.T) {
	s := statusPeer(t, protocol.StatusUnavailable)
	c := newTestClient(t, configFor(s.URL), WithFallbackCapacity(1))
	_, _ = c.Allow(context.Background(), "a")
	if _, e := c.Allow(context.Background(), "b"); e == nil {
		t.Fatal("capacity silently evicted active quota")
	}
	bad := configFor(s.URL)
	bad.LocalFallback.MaxPossibleReplicas = 0
	if _, e := New(bad); e == nil {
		t.Fatal("accepted zero replica upper bound")
	}
	for _, target := range []string{"http://localhost:9090", "https://localhost:9090"} {
		if _, e := New(configFor(target)); e == nil {
			t.Fatal("accepted HTTP check target", target)
		}
	}
}

type changingProvider struct {
	current atomic.Pointer[[]discovery.Node]
}

func (p *changingProvider) Snapshot() []discovery.Node { return *p.current.Load() }
func (p *changingProvider) Close() error               { return nil }
func TestMembershipChangesAndCloseWhileQueued(t *testing.T) {
	_, s := startServer(t, 0.001, 1)
	n, _ := discovery.Endpoint(s.URL)
	nodes := []discovery.Node{n}
	p := &changingProvider{}
	p.current.Store(&nodes)
	c := newTestClient(t, configFor(s.URL), WithProvider(p))
	d, e := c.Allow(context.Background(), "a")
	if e != nil || d.Source != Remote || !d.Allowed {
		t.Fatal(d, e)
	}
	empty := []discovery.Node{}
	p.current.Store(&empty)
	d, e = c.Allow(context.Background(), "a")
	if e != nil || d.Source != LocalFallback {
		t.Fatal(d, e)
	}
	p.current.Store(&nodes)
	d, e = c.Allow(context.Background(), "a")
	if e != nil || d.Source != Remote || d.Allowed {
		t.Fatal("owner state unexpectedly reset", d, e)
	}
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = c.Allow(context.Background(), "a") }()
	}
	_ = c.Close()
	wg.Wait()
}
func BenchmarkSDK(b *testing.B) {
	_, s := startServer(b, 1e12, 1000000)
	c, e := New(configFor(s.URL), WithRequestTimeout(time.Second), WithDialContext(testtcp.DialContext))
	if e != nil {
		b.Fatal(e)
	}
	defer c.Close()
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d, e := c.Allow(context.Background(), "tenant")
			if e != nil || d.Source != Remote {
				b.Errorf("%v %v", d, e)
			}
		}
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "checks/s")
}
