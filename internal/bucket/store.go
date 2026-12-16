// Package bucket implements one-token admission with synchronized bucket lifetimes.
package bucket

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alphadose/haxmap"
	"github.com/retail-ai-inc/limiter/protocol"
)

var (
	ErrCapacity = errors.New("bucket capacity exhausted")
	ErrClosed   = errors.New("bucket store closed")
)

type Config struct {
	Rate            float64
	Burst           int
	MaxEntries      int
	InitialCapacity uintptr
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
}

func ValidatePolicy(rate float64, burst int) error {
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) || burst <= 0 || uint64(burst) > 1<<53 {
		return fmt.Errorf("rate must be finite and positive, burst must be in [1, 2^53]")
	}
	return nil
}

type entry struct {
	tokens            float64
	updated, lastSeen time.Time
}
type Store struct {
	cfg     Config
	entries *haxmap.Map[string, *entry]
	stripes [1024]sync.Mutex
	count   atomic.Int64
	closed  atomic.Bool
	done    chan struct{}
	wg      sync.WaitGroup
}

func New(cfg Config) (*Store, error) {
	if err := ValidatePolicy(cfg.Rate, cfg.Burst); err != nil {
		return nil, err
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = 1_000_000
	}
	if cfg.InitialCapacity == 0 {
		cfg.InitialCapacity = 1024
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = 2 * time.Minute
	}
	if cfg.CleanupInterval == 0 {
		cfg.CleanupInterval = 30 * time.Second
	}
	if cfg.MaxEntries < 1 || cfg.IdleTimeout < 0 || cfg.CleanupInterval < 0 {
		return nil, errors.New("invalid bucket capacity or cleanup interval")
	}
	s := &Store{cfg: cfg, entries: haxmap.New[string, *entry](cfg.InitialCapacity), done: make(chan struct{})}
	s.wg.Add(1)
	go s.cleaner()
	return s, nil
}

func hash(key string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

func (s *Store) Allow(id string) (protocol.Decision, error) { return s.allow(id, time.Time{}) }

// fixedTime is used by deterministic tests. Production reads time after acquiring the lock.
func (s *Store) allow(id string, fixedTime time.Time) (protocol.Decision, error) {
	if !protocol.ValidClientID(id) {
		return protocol.Decision{}, errors.New("invalid clientId")
	}
	mu := &s.stripes[hash(id)%uint64(len(s.stripes))]
	mu.Lock()
	defer mu.Unlock()
	if s.closed.Load() {
		return protocol.Decision{}, ErrClosed
	}
	now := fixedTime
	if now.IsZero() {
		now = time.Now()
	}
	b, err := s.entryLocked(id, now)
	if err != nil {
		return protocol.Decision{}, err
	}
	return s.decideLocked(id, b, now), nil
}

// AllowBatch preserves request order and amortizes locking and lookup for runs
// of the same identity. It holds only one stripe at a time, for at most 128 checks.
// Like repeated Allow calls, an error does not roll back earlier admissions.
func (s *Store) AllowBatch(checks []protocol.Check) ([]protocol.Decision, error) {
	return s.allowBatch(checks, time.Time{})
}

func (s *Store) allowBatch(checks []protocol.Check, fixedTime time.Time) ([]protocol.Decision, error) {
	if len(checks) < 1 || len(checks) > protocol.MaxBatchItems {
		return nil, protocol.ErrFrame
	}
	// Validate the entire batch before consuming any tokens.
	for i, c := range checks {
		if (i == 0 || c.ClientID != checks[i-1].ClientID) && !protocol.ValidClientID(c.ClientID) {
			return nil, protocol.ErrFrame
		}
	}
	ds := make([]protocol.Decision, len(checks))
	for start := 0; start < len(checks); {
		id := checks[start].ClientID
		end := start + 1
		for end < len(checks) && checks[end].ClientID == id {
			end++
		}
		mu := &s.stripes[hash(id)%uint64(len(s.stripes))]
		mu.Lock()
		if s.closed.Load() {
			mu.Unlock()
			return nil, ErrClosed
		}
		now := fixedTime
		if now.IsZero() {
			now = time.Now()
		}
		b, err := s.entryLocked(id, now)
		if err != nil {
			mu.Unlock()
			return nil, err
		}
		for i := start; i < end; i++ {
			if i > start && fixedTime.IsZero() {
				now = time.Now()
			}
			ds[i] = s.decideLocked(id, b, now)
		}
		mu.Unlock()
		start = end
	}
	return ds, nil
}

// Caller holds the identity's stripe through lookup and all entry mutations.
func (s *Store) entryLocked(id string, now time.Time) (*entry, error) {
	b, ok := s.entries.Get(id)
	if !ok {
		for {
			n := s.count.Load()
			if n >= int64(s.cfg.MaxEntries) {
				return nil, ErrCapacity
			}
			if s.count.CompareAndSwap(n, n+1) {
				break
			}
		}
		b = &entry{tokens: float64(s.cfg.Burst), updated: now, lastSeen: now}
		// Creation, mutation and deletion all hold the same stripe: never GetOrCompute.
		s.entries.Set(id, b)
	}
	return b, nil
}

func (s *Store) decideLocked(id string, b *entry, now time.Time) protocol.Decision {
	if elapsed := now.Sub(b.updated).Seconds(); elapsed > 0 {
		b.tokens = math.Min(float64(s.cfg.Burst), b.tokens+elapsed*s.cfg.Rate)
		b.updated = now
	}
	if now.After(b.lastSeen) {
		b.lastSeen = now
	}
	d := protocol.Decision{ClientID: id}
	if b.tokens >= 1 {
		b.tokens--
		d.Allowed = true
	} else {
		wait := math.Ceil((1 - b.tokens) / s.cfg.Rate * 1000)
		// Extremely small, valid rates must not overflow the wire's duration.
		if wait >= float64(math.MaxInt64) {
			d.RetryAfterMs = math.MaxInt64
		} else {
			d.RetryAfterMs = max(1, int64(wait))
		}
	}
	d.Remaining = int(math.Floor(b.tokens))
	return d
}

func (s *Store) cleanup(now time.Time) {
	s.entries.ForEach(func(id string, observed *entry) bool {
		mu := &s.stripes[hash(id)%uint64(len(s.stripes))]
		mu.Lock()
		if current, ok := s.entries.Get(id); ok && current == observed && now.Sub(current.lastSeen) >= s.cfg.IdleTimeout {
			tokens := math.Min(float64(s.cfg.Burst), current.tokens+max(0, now.Sub(current.updated).Seconds())*s.cfg.Rate)
			if tokens >= float64(s.cfg.Burst) {
				s.entries.Del(id)
				s.count.Add(-1)
			}
		}
		mu.Unlock()
		return !s.closed.Load()
	})
}

func (s *Store) cleaner() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.CleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.cleanup(time.Now())
		case <-s.done:
			return
		}
	}
}

func (s *Store) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.done)
	}
	s.wg.Wait()
	return nil
}
