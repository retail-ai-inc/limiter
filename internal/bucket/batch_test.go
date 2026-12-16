package bucket

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/protocol"
)

func TestBatchMatchesSequentialDecisions(t *testing.T) {
	for _, rate := range []float64{0.001, 2.5, 1e6, 1e-300} {
		t.Run(fmt.Sprint(rate), func(t *testing.T) {
			cfg := Config{Rate: rate, Burst: 17}
			batch, sequential := testStore(t, cfg), testStore(t, cfg)
			rng := rand.New(rand.NewPCG(19, 73))
			now := time.Now()
			for round := range 300 {
				checks := make([]protocol.Check, 1+rng.IntN(protocol.MaxBatchItems))
				for i := range checks {
					id := fmt.Sprintf("tenant-%d", rng.IntN(8))
					if i > 0 && round%3 == 0 {
						id = checks[i-1].ClientID
					}
					checks[i].ClientID = id
				}
				// Include refill and backward clock movement between batches.
				now = now.Add(time.Duration(rng.IntN(1000)-100) * time.Millisecond)
				got, err := batch.allowBatch(checks, now)
				if err != nil {
					t.Fatal(err)
				}
				want := make([]protocol.Decision, len(checks))
				for i, c := range checks {
					want[i], err = sequential.allow(c.ClientID, now)
					if err != nil {
						t.Fatal(err)
					}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("round %d: got %+v, want %+v", round, got, want)
				}
			}
		})
	}
}

func TestBatchValidationCapacityAndClose(t *testing.T) {
	s := testStore(t, Config{Rate: 0.001, Burst: 3, MaxEntries: 1})
	for _, checks := range [][]protocol.Check{nil, make([]protocol.Check, 129), {{ClientID: "a"}, {ClientID: ""}}} {
		if _, err := s.AllowBatch(checks); err == nil {
			t.Fatal("accepted invalid batch")
		}
	}
	if s.count.Load() != 0 {
		t.Fatal("invalid batch consumed quota")
	}
	if _, err := s.AllowBatch([]protocol.Check{{ClientID: "a"}, {ClientID: "a"}, {ClientID: "b"}}); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	d, err := s.Allow("a")
	if err != nil || !d.Allowed || d.Remaining != 0 {
		t.Fatal("capacity error rolled back or duplicated earlier admissions", d, err)
	}
	_ = s.Close()
	if _, err := s.AllowBatch([]protocol.Check{{ClientID: "a"}}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestBatchConcurrentQuotaAndCleanup(t *testing.T) {
	s := testStore(t, Config{Rate: 0.001, Burst: 37, IdleTimeout: time.Nanosecond})
	now := time.Now()
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for worker := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				if worker%3 == 0 {
					s.cleanup(now.Add(time.Millisecond))
					continue
				}
				checks := []protocol.Check{{ClientID: "hot"}}
				if worker%3 == 1 {
					checks = make([]protocol.Check, protocol.MaxBatchItems)
					for i := range checks {
						checks[i].ClientID = "hot"
					}
				}
				var ds []protocol.Decision
				var err error
				if len(checks) == 1 {
					var d protocol.Decision
					d, err = s.allow("hot", now)
					ds = []protocol.Decision{d}
				} else {
					ds, err = s.allowBatch(checks, now)
				}
				if err != nil {
					t.Error(err)
					return
				}
				for _, d := range ds {
					if d.Allowed {
						accepted.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 37 || s.count.Load() != 1 {
		t.Fatalf("accepted=%d entries=%d", accepted.Load(), s.count.Load())
	}
}

func TestBatchConcurrentClose(t *testing.T) {
	s := testStore(t, Config{Rate: 1000, Burst: 100})
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				checks := []protocol.Check{{ClientID: "a"}, {ClientID: "a"}, {ClientID: "b"}}
				if _, err := s.AllowBatch(checks); err != nil && !errors.Is(err, ErrClosed) {
					t.Error(err)
				}
				if worker%4 == 0 {
					_ = s.Close()
				}
			}
		}()
	}
	wg.Wait()
}

func TestBatchCollidingStripesAndExactBalances(t *testing.T) {
	a, other := "tenant-a", ""
	for i := 0; other == ""; i++ {
		candidate := fmt.Sprintf("collision-%d", i)
		if hash(candidate)%1024 == hash(a)%1024 {
			other = candidate
		}
	}
	s := testStore(t, Config{Rate: 0.001, Burst: 37})
	now := time.Now()
	// Independent known balances, remaining tokens and retry durations.
	checks := make([]protocol.Check, 40)
	for i := range checks {
		checks[i].ClientID = a
	}
	ds, err := s.allowBatch(checks, now)
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range ds {
		wantRemaining := max(0, 36-i)
		if d.Allowed != (i < 37) || d.Remaining != wantRemaining || (i >= 37 && d.RetryAfterMs != 1_000_000) {
			t.Fatalf("decision %d: %+v", i, d)
		}
	}
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			checks := []protocol.Check{{ClientID: a}, {ClientID: other}, {ClientID: other}, {ClientID: a}}
			if worker%2 == 0 {
				checks[0], checks[1] = checks[1], checks[0]
			}
			for range 20 {
				ds, err := s.allowBatch(checks, now)
				if err != nil {
					t.Error(err)
					return
				}
				for i, d := range ds {
					if d.ClientID != checks[i].ClientID || (d.ClientID == a && d.Allowed) {
						t.Errorf("incorrect identity/balance: %+v", d)
					}
					if d.Allowed {
						accepted.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 37 || s.count.Load() != 2 {
		t.Fatalf("colliding identities shared/reset quota: accepted=%d entries=%d", accepted.Load(), s.count.Load())
	}
}

func BenchmarkBatchProcessing(b *testing.B) {
	for _, size := range []int{1, 16, 128} {
		for _, layout := range []string{"hot", "runs4", "alternating", "unique"} {
			for _, mode := range []string{"sequential", "batch"} {
				b.Run(fmt.Sprintf("n=%d/%s/%s", size, layout, mode), func(b *testing.B) {
					s, err := New(Config{Rate: 1e12, Burst: 1000000})
					if err != nil {
						b.Fatal(err)
					}
					defer s.Close()
					checks := make([]protocol.Check, size)
					for i := range checks {
						key := 0
						switch layout {
						case "runs4":
							key = i / 4
						case "alternating":
							key = i % 4
						case "unique":
							key = i
						}
						checks[i].ClientID = fmt.Sprintf("tenant-%d", key)
						_, _ = s.Allow(checks[i].ClientID)
					}
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							if mode == "batch" {
								if _, err := s.AllowBatch(checks); err != nil {
									b.Error(err)
								}
							} else {
								ds := make([]protocol.Decision, len(checks))
								for i, c := range checks {
									var checkErr error
									ds[i], checkErr = s.Allow(c.ClientID)
									if checkErr != nil {
										b.Error(checkErr)
									}
								}
							}
						}
					})
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*size), "ns/check")
				})
			}
		}
	}
}
