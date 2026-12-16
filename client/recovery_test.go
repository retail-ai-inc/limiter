package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/internal/testtcp"
	"github.com/retail-ai-inc/limiter/protocol"
)

func TestCircuitCountsConcurrentFailuresAsOneRound(t *testing.T) {
	w := &worker{}
	epoch, allowed := w.startAttempt()
	if !allowed {
		t.Fatal("fresh circuit rejected an attempt")
	}
	for range 8 {
		w.recordFailure(epoch, false)
	}
	if w.circuitOpen() || w.failures != 1 {
		t.Fatal("one concurrent failure round opened the circuit", w.failures)
	}
	for range 2 {
		epoch, _ := w.startAttempt()
		w.recordFailure(epoch, false)
	}
	if !w.circuitOpen() || w.failures != 3 {
		t.Fatal("three independent failure rounds did not open the circuit", w.failures)
	}
}

// Model a deadline whose timer callback has not been scheduled yet.
type delayedDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c delayedDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestElapsedDeadlinePreservesUntouchedSocket(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	var dials atomic.Int64
	c := newTestClient(t, configFor(peer.URL), WithDialContext(func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return testtcp.DialContext(ctx, network, address)
	}))
	node, _ := discovery.Endpoint(peer.URL)
	pool := newConnectionPool(c.opts, node)
	defer pool.close()
	live, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "tenant"}}}
	if _, err := pool.check(live, req); err != nil {
		t.Fatal(err)
	}
	late := delayedDeadlineContext{context.Background(), time.Now().Add(-time.Millisecond)}
	if _, err := pool.check(late, req); !errors.Is(err, errUnsentDeadline) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("elapsed deadline was not classified as unsent", err)
	}
	if h.Stats().Batches != 1 || len(pool.idle) != 1 {
		t.Fatal("expired check touched the socket or consumed quota")
	}
	if _, err := pool.check(live, req); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 1 || h.Stats().Batches != 2 {
		t.Fatal("healthy connection was discarded", dials.Load(), h.Stats())
	}
}

func TestPoolWaitDeadlineIsLocalFailure(t *testing.T) {
	c := newTestClient(t, configFor("127.0.0.1:9090"), WithDialContext(func(context.Context, string, string) (net.Conn, error) {
		t.Error("pool wait expiration dialed owner")
		return nil, ErrUnavailable
	}))
	node, _ := discovery.Endpoint("127.0.0.1:9090")
	p := newConnectionPool(c.opts, node)
	defer p.close()
	for range cap(p.slots) {
		p.slots <- struct{}{}
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancel()
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "tenant"}}}
	if _, err := p.check(ctx, req); !errors.Is(err, errUnsentDeadline) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("pool wait expiration was classified as owner failure", err)
	}
	if len(p.slots) != cap(p.slots) {
		t.Fatal("failed waiter changed pool capacity")
	}
}

func TestCollectReadyPreservesOrderAndBoundsWork(t *testing.T) {
	makePending := func(ctx context.Context, id string) *pending {
		return &pending{ctx: ctx, id: id, result: make(chan result, 1)}
	}
	w := &worker{queue: make(chan *pending, 4096)}
	first := makePending(context.Background(), "first")
	for i := range 129 {
		w.queue <- makePending(context.Background(), fmt.Sprint(i))
	}
	batch := w.collectReady([]*pending{first})
	if len(batch) != protocol.MaxBatchItems || len(w.queue) != 2 {
		t.Fatal(len(batch), len(w.queue))
	}
	for i, r := range batch[1:] {
		if r.id != fmt.Sprint(i) {
			t.Fatal("reordered check", i, r.id)
		}
	}
	for len(w.queue) > 0 {
		<-w.queue
	}
	late := delayedDeadlineContext{context.Background(), time.Now().Add(-time.Millisecond)}
	expired := make([]*pending, cap(w.queue))
	for i := range expired {
		expired[i] = makePending(late, "expired")
		w.queue <- expired[i]
	}
	batch = w.collectReady([]*pending{first})
	if len(batch) != 1 || len(w.queue) != cap(w.queue)-(protocol.MaxBatchItems-1) {
		t.Fatal("expired work was sent or drain was unbounded", len(batch), len(w.queue))
	}
	for _, r := range expired[:protocol.MaxBatchItems-1] {
		select {
		case out := <-r.result:
			if !errors.Is(out.err, ErrUnavailable) {
				t.Fatal(out.err)
			}
		default:
			t.Fatal("expired caller was abandoned")
		}
	}
}

func TestExpiredBatchDoesNotCountAsOwnerFailure(t *testing.T) {
	c := newTestClient(t, configFor("127.0.0.1:9090"), WithDialContext(func(context.Context, string, string) (net.Conn, error) {
		t.Error("expired batch dialed owner")
		return nil, ErrUnavailable
	}))
	node, _ := discovery.Endpoint("127.0.0.1:9090")
	w := newWorker(c, node)
	defer w.cancel()
	defer w.pool.close()
	r := &pending{ctx: delayedDeadlineContext{context.Background(), time.Now().Add(-time.Millisecond)}, id: "tenant", result: make(chan result, 1)}
	w.send([]*pending{r})
	if out := <-r.result; !errors.Is(out.err, ErrUnavailable) {
		t.Fatal(out.err)
	}
	if w.failures != 0 || w.circuitOpen() {
		t.Fatal("local expiration affected owner health")
	}
}

func TestFirstRecoveryProbeStartsWithoutCooldown(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	var dials atomic.Int64
	probe := make(chan struct{})
	c := newTestClient(t, configFor(peer.URL), WithRequestTimeout(5*time.Millisecond), WithDialContext(func(ctx context.Context, network, address string) (net.Conn, error) {
		n := dials.Add(1)
		if n <= 3 {
			return nil, errors.New("temporary dial failure")
		}
		if n == 4 {
			close(probe)
		}
		return testtcp.DialContext(ctx, network, address)
	}))
	node, _ := discovery.Endpoint(peer.URL)
	w := newWorker(c, node)
	defer func() { w.cancel(); w.wg.Wait(); w.pool.close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 3 {
		r := &pending{ctx: ctx, id: "tenant", result: make(chan result, 1)}
		w.send([]*pending{r})
		if out := <-r.result; !errors.Is(out.err, ErrUnavailable) {
			t.Fatal(out.err)
		}
	}
	select {
	case <-probe:
	case <-ctx.Done():
		t.Fatal("first recovery waited for cooldown")
	}
	for w.circuitOpen() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if w.circuitOpen() || h.Stats().Probes != 1 || h.Stats().Batches != 0 || c.opts.timeout != 5*time.Millisecond {
		t.Fatal("recovery changed quota/budget or failed", h.Stats())
	}
}

func TestEarlierCallerDeadlineDoesNotUseFallback(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	c := newTestClient(t, configFor(peer.URL), WithRequestTimeout(time.Minute), WithBatchWait(30*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Allow(ctx, "tenant"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("caller deadline was converted to a quota decision", err)
	}
	if c.Stats() != (Stats{}) || h.Stats().Batches != 0 {
		t.Fatal("caller deadline consumed remote or fallback quota", c.Stats(), h.Stats())
	}
}

func TestFailedImmediateProbeKeepsCooldown(t *testing.T) {
	var dials atomic.Int64
	c := newTestClient(t, configFor("limiter.test:9090"), WithRequestTimeout(5*time.Millisecond), WithDialContext(func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("owner unavailable")
	}))
	node, _ := discovery.Endpoint("limiter.test:9090")
	w := newWorker(c, node)
	defer func() { w.cancel(); w.wg.Wait(); w.pool.close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 3 {
		r := &pending{ctx: ctx, id: "tenant", result: make(chan result, 1)}
		w.send([]*pending{r})
		<-r.result
	}
	w.wg.Wait()
	w.mu.Lock()
	open, probing, retry := w.open, w.probing, w.probeAt
	w.mu.Unlock()
	if !open || probing || !retry.After(time.Now()) || dials.Load() != 4 {
		t.Fatal("failed probe did not retain cooldown", open, probing, dials.Load())
	}
	for range 32 {
		w.maybeProbe()
	}
	w.wg.Wait()
	if dials.Load() != 4 {
		t.Fatal("failed probes bypassed cooldown", dials.Load())
	}
}

func TestExplicitOwnerRefusalKeepsCooldown(t *testing.T) {
	var checks, pings atomic.Int64
	var peers sync.WaitGroup
	c := newTestClient(t, configFor("limiter.test:9090"), WithDialContext(func(context.Context, string, string) (net.Conn, error) {
		client, peer := net.Pipe()
		peers.Add(1)
		go func() {
			defer peers.Done()
			defer peer.Close()
			frame, err := protocol.ReadFrame(peer)
			if err != nil {
				return
			}
			status := protocol.StatusUnavailable
			if frame.Operation == protocol.OpPing {
				pings.Add(1)
				status = protocol.StatusOK
			} else {
				checks.Add(1)
			}
			_ = protocol.WriteFrame(peer, frame.Operation|0x80, []byte{status})
		}()
		return client, nil
	}))
	node, _ := discovery.Endpoint("limiter.test:9090")
	w := newWorker(c, node)
	defer func() { w.cancel(); w.wg.Wait(); w.pool.close(); peers.Wait() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 3 {
		r := &pending{ctx: ctx, id: "tenant", result: make(chan result, 1)}
		w.send([]*pending{r})
		if out := <-r.result; !errors.Is(out.err, errOwnerUnavailable) {
			t.Fatal(out.err)
		}
	}
	w.maybeProbe()
	w.wg.Wait()
	w.mu.Lock()
	open, retry := w.open, w.probeAt
	w.mu.Unlock()
	if !open || !retry.After(time.Now()) || checks.Load() != 3 || pings.Load() != 0 {
		t.Fatal("explicit refusal triggered immediate retry", open, checks.Load(), pings.Load())
	}
}

func TestMixedFailureRoundsPreserveOwnerRefusal(t *testing.T) {
	w := &worker{}
	for _, rejected := range []bool{true, false, false} {
		epoch, _ := w.startAttempt()
		w.recordFailure(epoch, rejected)
	}
	if !w.open || !w.probeAt.After(time.Now()) {
		t.Fatal("later transport failures erased an explicit refusal")
	}
	w.recordSuccess()
	for range 3 {
		epoch, _ := w.startAttempt()
		w.recordFailure(epoch, false)
	}
	if !w.open || w.ownerRejected || w.probeAt.After(time.Now()) {
		t.Fatal("fresh success did not clear the earlier refusal")
	}
}

func TestQueuedCheckCannotConsumeAfterInternalBudget(t *testing.T) {
	c := newTestClient(t, configFor("127.0.0.1:9090"), WithRequestTimeout(5*time.Millisecond), WithDialContext(func(context.Context, string, string) (net.Conn, error) {
		t.Error("expired queued check reached transport")
		return nil, ErrUnavailable
	}))
	nodes := c.provider.Snapshot()
	w := newWorker(c, nodes[0])
	defer w.cancel()
	defer w.pool.close()
	// Hold the queue without starting the collector, then release it after Allow
	// has exhausted its own budget while the caller context remains live.
	c.nodes = nodes
	c.workers[nodes[0]] = w
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan result, 1)
	go func() {
		d, err := c.Allow(ctx, "tenant")
		done <- result{decision: d.Decision, err: err}
	}()
	r := <-w.queue
	select {
	case out := <-done:
		if out.err != nil || !out.decision.Allowed {
			t.Fatal(out)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("internal budget did not expire")
	}
	if ctx.Err() != nil || r.active() {
		t.Fatal("caller was canceled or expired work remained active")
	}
	w.send([]*pending{r})
	if w.failures != 0 || c.Stats().LocalDecisions != 1 || c.Stats().RemoteDecisions != 0 {
		t.Fatal("expired work changed owner health or quota", c.Stats())
	}
}

func TestSuccessfulAttemptInvalidatesOlderFailures(t *testing.T) {
	w := &worker{}
	old, _ := w.startAttempt()
	w.recordSuccess()
	for range 8 {
		w.recordFailure(old, false)
	}
	if w.failures != 0 || w.circuitOpen() {
		t.Fatal("older in-flight failures overrode newer health evidence")
	}
	current, _ := w.startAttempt()
	w.recordFailure(current, false)
	if w.failures != 1 {
		t.Fatal("new failure round was ignored")
	}
}

func TestUnusedConnectionSurvivesExpiredRequest(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var dials atomic.Int64
	c := newTestClient(t, configFor(peer.URL), WithDialContext(func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := testtcp.DialContext(ctx, network, address)
		if dials.Add(1) == 1 && err == nil {
			// The connection is established but this request has already expired.
			cancel()
		}
		return conn, err
	}))
	node, _ := discovery.Endpoint(peer.URL)
	pool := newConnectionPool(c.opts, node)
	defer pool.close()
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "tenant"}}}
	if _, err := pool.check(ctx, req); !errors.Is(err, ErrUnavailable) {
		t.Fatal("expired request was not rejected", err)
	}
	if h.Stats().Batches != 0 {
		t.Fatal("expired request consumed tokens")
	}
	if len(pool.idle) != 1 {
		t.Fatal("unused healthy connection was discarded")
	}
	// Cancellation before I/O must also preserve an existing idle connection.
	for range 100 {
		if _, err := pool.check(ctx, req); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	live, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if _, err := pool.check(live, req); err != nil {
		t.Fatal("connection was not reusable", err)
	}
	if dials.Load() != 1 || h.Stats().Batches != 1 {
		t.Fatal("unused connection was redialed or expired checks were sent", dials.Load(), h.Stats())
	}
}

func TestRecoveryCanConnectBeyondCheckBudgetWithoutConsumingQuota(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	var dials atomic.Int64
	c := newTestClient(t, configFor(peer.URL), WithRequestTimeout(5*time.Millisecond), WithDialContext(func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		timer := time.NewTimer(20 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return testtcp.DialContext(ctx, network, address)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	nodes := c.provider.Snapshot()
	w, err := c.getWorker(nodes[0], nodes)
	if err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.open = true
	w.mu.Unlock()
	w.maybeProbe()
	if d, err := c.Allow(context.Background(), "tenant"); err != nil || d.Source != LocalFallback {
		t.Fatal("recovery blocked admission or bypassed fallback", d, err)
	}
	until := time.Now().Add(time.Second)
	for w.circuitOpen() && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if w.circuitOpen() {
		t.Fatal("recovery reused the short admission budget")
	}
	if h.Stats().Batches != 0 || h.Stats().Probes != 1 {
		t.Fatal("recovery consumed quota", h.Stats())
	}
	if c.opts.timeout != 5*time.Millisecond {
		t.Fatal("recovery changed the admission budget")
	}
	// Verify socket reuse independently of scheduler timing under the race
	// detector. Allow's configured budget above remains exactly five milliseconds.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := w.pool.check(ctx, protocol.Request{Checks: []protocol.Check{{ClientID: "tenant"}}}); err != nil {
		t.Fatal("recovery did not leave a reusable connection", err)
	}
	if dials.Load() != 1 || h.Stats().Batches != 1 {
		t.Fatal("connection was redialed or admission was replayed", dials.Load(), h.Stats())
	}
}

func TestCloseCancelsBackgroundRecovery(t *testing.T) {
	started := make(chan struct{})
	c := newTestClient(t, configFor("limiter.test:9090"), WithRequestTimeout(5*time.Millisecond), WithDialContext(func(ctx context.Context, _, _ string) (net.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	nodes := c.provider.Snapshot()
	w, err := c.getWorker(nodes[0], nodes)
	if err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.open = true
	w.mu.Unlock()
	w.maybeProbe()
	<-started
	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown waited for recovery's network timeout")
	}
}
