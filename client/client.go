package client

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/discovery/k8s"
	"github.com/retail-ai-inc/limiter/discovery/static"
	"github.com/retail-ai-inc/limiter/internal/bucket"
	"github.com/retail-ai-inc/limiter/protocol"
)

type Stats struct{ RemoteDecisions, RemoteDenied, LocalDecisions, LocalDenied, Errors uint64 }
type Client struct {
	opts                                           options
	provider                                       discovery.Provider
	fallback                                       *bucket.Store
	ctx                                            context.Context
	cancel                                         context.CancelFunc
	mu                                             sync.RWMutex
	workers                                        map[discovery.Node]*worker
	nodes                                          []discovery.Node
	closed                                         bool
	wg                                             sync.WaitGroup
	closeOnce                                      sync.Once
	remote, remoteDenied, local, localDenied, errs atomic.Uint64
}

func New(cfg Config, opts ...Option) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	o := options{timeout: 5 * time.Millisecond, batchWait: 250 * time.Microsecond, maxEntries: 100_000}
	for _, f := range opts {
		f(&o)
	}
	if o.timeout <= 0 || o.batchWait < 0 || o.batchWait >= o.timeout || o.maxEntries <= 0 {
		return nil, errors.New("invalid client timeouts or capacity")
	}
	ctx, cancel := context.WithCancel(context.Background())
	provider := o.provider
	if provider == nil {
		var err error
		switch cfg.Discovery.Type {
		case "static":
			provider, err = static.New(cfg.Discovery.Targets)
		case "k8s":
			provider, err = k8s.New(ctx, cfg.Discovery.Targets)
		}
		if err != nil {
			cancel()
			return nil, err
		}
	}
	store, err := bucket.New(bucket.Config{Rate: cfg.Rate / float64(cfg.LocalFallback.MaxPossibleReplicas), Burst: 1, MaxEntries: o.maxEntries})
	if err != nil {
		cancel()
		_ = provider.Close()
		return nil, err
	}
	if o.dial == nil {
		o.dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	return &Client{opts: o, provider: provider, fallback: store, ctx: ctx, cancel: cancel, workers: make(map[discovery.Node]*worker)}, nil
}

func (c *Client) Stats() Stats {
	return Stats{c.remote.Load(), c.remoteDenied.Load(), c.local.Load(), c.localDenied.Load(), c.errs.Load()}
}

func (c *Client) localDecision(ctx context.Context, id string) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if c.ctx.Err() != nil {
		return Decision{}, ErrClosed
	}
	d, err := c.fallback.Allow(id)
	if err != nil {
		if errors.Is(err, bucket.ErrClosed) {
			return Decision{}, ErrClosed
		}
		c.errs.Add(1)
		return Decision{}, err
	}
	c.local.Add(1)
	if !d.Allowed {
		c.localDenied.Add(1)
	}
	return Decision{Decision: d, Source: LocalFallback}, nil
}

func (c *Client) Allow(ctx context.Context, id string) (Decision, error) {
	if !protocol.ValidClientID(id) {
		return Decision{}, ErrInvalidClientID
	}
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if c.ctx.Err() != nil {
		return Decision{}, ErrClosed
	}
	// Include discovery and routing without allocating a timer on fallback paths.
	deadline := time.Now().Add(c.opts.timeout)
	callerDeadline, hasCallerDeadline := ctx.Deadline()
	if hasCallerDeadline && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	nodes := c.provider.Snapshot()
	node, _ := discovery.Owner(id, nodes)
	// Reconcile even an empty snapshot so removed owners cannot retain sockets.
	w, err := c.getWorker(node, nodes)
	if err != nil {
		if errors.Is(err, ErrUnavailable) {
			return c.localDecision(ctx, id)
		}
		return Decision{}, err
	}
	if w == nil || w.circuitOpen() {
		return c.localDecision(ctx, id)
	}
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		if hasCallerDeadline && !time.Now().Before(callerDeadline) {
			return Decision{}, context.DeadlineExceeded
		}
		return c.localDecision(ctx, id)
	}
	// Keep the original cancellation context and absolute deadline. A private
	// timer avoids a child context, its Done channel and parent registration for
	// every check; the batch still uses the original deadlines for socket I/O.
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	r := &pending{ctx: ctx, deadline: deadline, id: id, result: make(chan result, 1)}
	if w.ctx.Err() != nil {
		return c.localDecision(ctx, id)
	}
	// Keep the hot enqueue/wait selects off the shared cancellation channels.
	// A retiring worker completes its queued, collecting, and in-flight checks.
	select {
	case w.queue <- r:
	default:
		return c.localDecision(ctx, id)
	}
	// Cover cancellation between the pre-check and enqueue, including an
	// enqueue after the worker has finished draining its queue.
	if w.ctx.Err() != nil {
		return c.localDecision(ctx, id)
	}
	var out result
	select {
	case out = <-r.result:
	case <-ctx.Done():
		return Decision{}, ctx.Err()
	case <-timer.C:
		if err := ctx.Err(); err != nil {
			return Decision{}, err
		}
		if hasCallerDeadline && !time.Now().Before(callerDeadline) {
			return Decision{}, context.DeadlineExceeded
		}
		return c.localDecision(ctx, id)
	}
	// A result send can commit the select before cancellation wakes this
	// goroutine. Caller cancellation and shutdown still take precedence.
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if c.ctx.Err() != nil {
		return Decision{}, ErrClosed
	}
	if out.err != nil {
		if errors.Is(out.err, ErrUnavailable) {
			return c.localDecision(ctx, id)
		}
		c.errs.Add(1)
		return Decision{}, out.err
	}
	c.remote.Add(1)
	if !out.decision.Allowed {
		c.remoteDenied.Add(1)
	}
	return Decision{Decision: out.decision, Source: Remote}, nil
}

func (c *Client) getWorker(node discovery.Node, nodes []discovery.Node) (*worker, error) {
	key := node
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, ErrClosed
	}
	if sameSnapshot(c.nodes, nodes) {
		if len(nodes) == 0 {
			c.mu.RUnlock()
			return nil, nil
		}
		if w := c.workers[key]; w != nil {
			c.mu.RUnlock()
			return w, nil
		}
	}
	c.mu.RUnlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	// Refresh under the reconciliation lock. An older caller must not restore
	// removed owners or cancel workers created from a newer snapshot.
	current := c.provider.Snapshot()
	if !sameSnapshot(c.nodes, current) {
		present := make(map[discovery.Node]struct{}, len(current))
		for _, n := range current {
			present[n] = struct{}{}
		}
		for key, w := range c.workers {
			if _, ok := present[key]; !ok {
				w.cancel()
				delete(c.workers, key)
			}
		}
		c.nodes = current
	}
	if len(current) == 0 {
		return nil, nil
	}
	if !slices.Contains(current, node) {
		return nil, ErrUnavailable
	}
	if w := c.workers[key]; w != nil {
		return w, nil
	}
	w := newWorker(c, node)
	c.workers[key] = w
	c.wg.Add(1)
	go func() { defer c.wg.Done(); w.run() }()
	return w, nil
}

func sameSnapshot(a, b []discovery.Node) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.cancel()
		c.mu.Unlock()
		c.wg.Wait()
		_ = c.provider.Close()
		_ = c.fallback.Close()
	})
	return nil
}
