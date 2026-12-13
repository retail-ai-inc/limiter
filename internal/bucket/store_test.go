package bucket

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testStore(t *testing.T, c Config) *Store {
	t.Helper()
	s, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestConcurrentFirstAdmission(t *testing.T) {
	s := testStore(t, Config{Rate: 100, Burst: 20})
	now := time.Now()
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for range 512 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, err := s.allow("tenant", now)
			if err != nil {
				t.Error(err)
				return
			}
			if d.Allowed {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := accepted.Load(); got != 20 {
		t.Fatalf("accepted %d, want 20", got)
	}
	if s.count.Load() != 1 {
		t.Fatal("created duplicate entries")
	}
}

func TestFractionalRefillAndIndependentClients(t *testing.T) {
	s := testStore(t, Config{Rate: 2, Burst: 1})
	now := time.Now()
	first, _ := s.allow("a", now)
	if !first.Allowed {
		t.Fatal(first)
	}
	d, _ := s.allow("a", now.Add(250*time.Millisecond))
	if d.Allowed || d.RetryAfterMs != 250 {
		t.Fatal(d)
	}
	d, _ = s.allow("a", now.Add(500*time.Millisecond))
	if !d.Allowed {
		t.Fatal(d)
	}
	d, _ = s.allow("b", now)
	if !d.Allowed {
		t.Fatal("clients share balance")
	}
	// A clock moving backwards cannot manufacture refill.
	d, _ = s.allow("a", now)
	if d.Allowed {
		t.Fatal("backward time refilled bucket")
	}
}

func TestCleanupDoesNotResetDepletedBuckets(t *testing.T) {
	s := testStore(t, Config{Rate: 0.1, Burst: 1, MaxEntries: 1, IdleTimeout: time.Millisecond})
	now := time.Now()
	_, _ = s.allow("a", now)
	s.cleanup(now.Add(time.Second))
	if _, err := s.allow("b", now); !errors.Is(err, ErrCapacity) {
		t.Fatalf("depleted entry evicted: %v", err)
	}
	s.cleanup(now.Add(11 * time.Second))
	if d, err := s.allow("b", now.Add(11*time.Second)); err != nil || !d.Allowed {
		t.Fatalf("full idle bucket not reclaimed: %v %v", d, err)
	}
}

func TestCleanupConcurrentWithTraffic(t *testing.T) {
	s := testStore(t, Config{Rate: 0.001, Burst: 3, IdleTimeout: time.Nanosecond})
	now := time.Now()
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if i%2 == 0 {
					s.cleanup(now.Add(time.Millisecond))
				} else {
					d, e := s.allow("same", now)
					if e != nil {
						t.Error(e)
					}
					if d.Allowed {
						accepted.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 3 {
		t.Fatalf("cleanup reset quota: %d", accepted.Load())
	}
}

func TestPolicyValidationAndClose(t *testing.T) {
	for _, r := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		if _, err := New(Config{Rate: r, Burst: 1}); err == nil {
			t.Fatalf("accepted rate %v", r)
		}
	}
	s := testStore(t, Config{Rate: 1, Burst: 1})
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Close() }()
	}
	wg.Wait()
	if _, err := s.Allow("a"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func BenchmarkAllow(b *testing.B) {
	for _, keys := range []int{1, 4096} {
		b.Run(fmt.Sprintf("keys=%d", keys), func(b *testing.B) {
			s, err := New(Config{Rate: 1e12, Burst: 1_000_000, MaxEntries: 5000})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			ids := make([]string, keys)
			for i := range ids {
				ids[i] = fmt.Sprintf("tenant-%d", i)
				_, _ = s.Allow(ids[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if _, err := s.Allow(ids[i%keys]); err != nil {
						b.Error(err)
					}
					i++
				}
			})
		})
	}
}

func TestBurstLimitUsesIntegerPrecision(t *testing.T) {
	maximum := uint64(1) << 53
	if uint64(math.MaxInt) <= maximum {
		t.Skip("requires 64-bit int")
	}
	if err := ValidatePolicy(1, int(maximum)); err != nil {
		t.Fatal(err)
	}
	if err := ValidatePolicy(1, int(maximum+1)); err == nil {
		t.Fatal("accepted a burst above the exactly representable limit")
	}
}
