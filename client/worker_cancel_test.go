package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
)

func TestWorkerRetirementCompletesPending(t *testing.T) {
	for _, stage := range []string{"queue", "collecting", "waiting-for-slot"} {
		t.Run(stage, func(t *testing.T) {
			c, err := New(configFor("127.0.0.1:9090"), WithRequestTimeout(time.Minute), WithBatchWait(30*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			w := newWorker(c, discovery.Node{ID: "owner", URL: "tcp://127.0.0.1:9090"})
			defer w.cancel()
			n := 1
			if stage == "queue" {
				n = cap(w.queue)
				w.cancel()
			} else if stage == "waiting-for-slot" {
				n = 128
				for range cap(w.slots) {
					w.slots <- struct{}{}
				}
			}
			checks := make([]*pending, n)
			for i := range checks {
				checks[i] = &pending{ctx: context.Background(), id: "tenant", result: make(chan result, 1)}
				w.queue <- checks[i]
			}
			done := make(chan struct{})
			go func() { w.run(); close(done) }()
			if stage != "queue" {
				deadline := time.Now().Add(2 * time.Second)
				for len(w.queue) != 0 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if len(w.queue) != 0 {
					t.Fatal("worker did not collect pending checks")
				}
				w.cancel()
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("worker retirement blocked")
			}
			for i, p := range checks {
				select {
				case out := <-p.result:
					if !errors.Is(out.err, ErrUnavailable) {
						t.Fatalf("pending %d: %v", i, out.err)
					}
				default:
					t.Fatalf("pending %d was abandoned at %s", i, stage)
				}
			}
		})
	}
}

func TestCloseWakesLongBudgetCallers(t *testing.T) {
	c, err := New(configFor("127.0.0.1:9090"), WithRequestTimeout(time.Minute), WithBatchWait(30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := c.Allow(context.Background(), "tenant"); !errors.Is(err, ErrClosed) {
				t.Errorf("closed client: %v", err)
			}
		}()
	}
	close(start)
	// Exercise both already-enqueued callers and concurrent enqueue/close races.
	time.Sleep(10 * time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("callers waited for the minute-long budget after Close")
	}
}
