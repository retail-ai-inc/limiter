package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/protocol"
)

type pending struct {
	ctx    context.Context
	id     string
	result chan result
}
type result struct {
	decision protocol.Decision
	err      error
}
type worker struct {
	pool          *connectionPool
	client        *Client
	ctx           context.Context
	cancel        context.CancelFunc
	queue         chan *pending
	slots         chan struct{}
	wg            sync.WaitGroup
	mu            sync.Mutex
	failures      int
	open, probing bool
	probeAt       time.Time
}

func newWorker(c *Client, n discovery.Node) *worker {
	ctx, cancel := context.WithCancel(c.ctx)
	return &worker{pool: newConnectionPool(c.opts, n), client: c, ctx: ctx, cancel: cancel, queue: make(chan *pending, 4096), slots: make(chan struct{}, 8)}
}
func (w *worker) circuitOpen() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.open }
func (w *worker) recordFailure() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failures++
	if w.failures >= 3 && !w.open {
		w.open = true
		w.probeAt = time.Now().Add(time.Second + time.Duration(rand.Int64N(int64(200*time.Millisecond))))
	}
}
func (w *worker) recordSuccess() { w.mu.Lock(); w.failures = 0; w.open = false; w.mu.Unlock() }

func (w *worker) run() {
	stopClose := context.AfterFunc(w.ctx, w.pool.close)
	defer stopClose()
	defer w.pool.close()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	probeTicker := time.NewTicker(250 * time.Millisecond)
	defer probeTicker.Stop()
	var tick <-chan time.Time
	batch := make([]*pending, 0, protocol.MaxBatchItems)
	defer func() {
		failPending(batch, ErrUnavailable)
		for {
			select {
			case r := <-w.queue:
				failPending([]*pending{r}, ErrUnavailable)
			default:
				w.wg.Wait()
				return
			}
		}
	}()
	flush := func() {
		if len(batch) == 0 {
			return
		}
		copyBatch := batch
		batch = make([]*pending, 0, protocol.MaxBatchItems)
		timer.Stop()
		tick = nil
		select {
		case w.slots <- struct{}{}:
		case <-w.ctx.Done():
			failPending(copyBatch, ErrUnavailable)
			return
		}
		w.wg.Add(1)
		go func() { defer w.wg.Done(); defer func() { <-w.slots }(); w.send(copyBatch) }()
	}
	for {
		select {
		case <-w.ctx.Done():
			return
		case r := <-w.queue:
			if r.ctx.Err() != nil {
				continue
			}
			batch = append(batch, r)
			if len(batch) == 1 {
				timer.Reset(w.client.opts.batchWait)
				tick = timer.C
			}
			if len(batch) >= protocol.MaxBatchItems || w.client.opts.batchWait == 0 {
				flush()
			}
		case <-tick:
			flush()
		case <-probeTicker.C:
			w.maybeProbe()
		}
	}
}

func failPending(batch []*pending, err error) {
	for _, r := range batch {
		r.result <- result{err: err}
	}
}

func (w *worker) send(batch []*pending) {
	live := batch[:0]
	for _, r := range batch {
		if r.ctx.Err() == nil {
			live = append(live, r)
		}
	}
	if len(live) == 0 {
		return
	}
	if w.circuitOpen() {
		failPending(live, ErrUnavailable)
		return
	}
	request := protocol.Request{Checks: make([]protocol.Check, len(live))}
	var deadline time.Time
	for i, r := range live {
		request.Checks[i] = protocol.Check{ClientID: r.id}
		d, ok := r.ctx.Deadline()
		if !ok {
			d = time.Now().Add(w.client.opts.timeout)
		}
		if d.After(deadline) {
			deadline = d
		}
	}
	// Do not give a queued batch a fresh network budget. It may continue only
	// while at least one check's original deadline remains live.
	ctx, cancel := context.WithDeadline(w.ctx, deadline)
	defer cancel()
	decisions, err := w.pool.check(ctx, request)
	if err != nil {
		if errors.Is(err, ErrUnavailable) {
			w.recordFailure()
		}
		failPending(live, err)
		return
	}
	w.recordSuccess()
	for i, d := range decisions {
		live[i].result <- result{decision: d}
	}
}

func (w *worker) maybeProbe() {
	w.mu.Lock()
	if !w.open || w.probing || time.Now().Before(w.probeAt) {
		w.mu.Unlock()
		return
	}
	w.probing = true
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ctx, cancel := context.WithTimeout(w.ctx, w.client.opts.timeout)
		defer cancel()
		ok := w.pool.ping(ctx) == nil
		w.mu.Lock()
		defer w.mu.Unlock()
		w.probing = false
		if ok {
			w.open = false
			w.failures = 0
		} else {
			w.probeAt = time.Now().Add(time.Second + time.Duration(rand.Int64N(int64(200*time.Millisecond))))
		}
	}()
}
