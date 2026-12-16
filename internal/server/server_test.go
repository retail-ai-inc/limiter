package server

import (
	"net"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"context"
	"encoding/binary"
	"github.com/retail-ai-inc/limiter/internal/testtcp"
	"github.com/retail-ai-inc/limiter/protocol"
)

func exchange(t *testing.T, c net.Conn, op byte, body []byte) protocol.Frame {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if err := protocol.WriteFrame(c, op, body); err != nil {
		t.Fatal(err)
	}
	f, err := protocol.ReadFrame(c)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func TestOrderedDecisionsAndRepeatedClients(t *testing.T) {
	s, err := New(Config{Rate: 0.001, Burst: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	peer := testtcp.NewServer(s.Serve)
	defer peer.Close()
	n := peer.URL[len("tcp://"):]
	c, err := testtcp.DialContext(context.Background(), "tcp", n)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "a"}, {ClientID: "b"}, {ClientID: "a"}}}
	body, _ := protocol.EncodeChecks(req)
	f := exchange(t, c, protocol.OpCheck, body)
	ds, err := protocol.DecodeDecisions(f.Payload, req.Checks)
	if err != nil || len(ds) != 3 || !ds[0].Allowed || !ds[1].Allowed || ds[2].Allowed {
		t.Fatal(ds, err)
	}
	if f.Operation != protocol.OpCheckReply {
		t.Fatal(f.Operation)
	}
	if f = exchange(t, c, protocol.OpPing, nil); f.Operation != protocol.OpPingReply || f.Payload[0] != 0 {
		t.Fatal(f)
	}
	if s.Stats().Connections != 1 {
		t.Fatal("did not reuse connection")
	}
}

func TestConcurrentBatchesDoNotOverspendQuota(t *testing.T) {
	s, err := New(Config{Rate: 1e-9, Burst: 37})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checks := make([]protocol.Check, protocol.MaxBatchItems)
	for i := range checks {
		checks[i].ClientID = "hot"
	}
	body, err := protocol.EncodeChecks(protocol.Request{Checks: checks})
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ds, err := protocol.DecodeDecisions(s.check(body), checks)
			if err != nil {
				t.Error(err)
				return
			}
			for _, d := range ds {
				if d.Allowed {
					accepted.Add(1)
				}
				if d.Remaining < 0 || (!d.Allowed && d.RetryAfterMs <= 0) {
					t.Errorf("invalid decision: %+v", d)
				}
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 37 {
		t.Fatalf("accepted %d, want 37", accepted.Load())
	}
}
func TestInvalidBatchHasNoSideEffects(t *testing.T) {
	s, _ := New(Config{Rate: 0.001, Burst: 1})
	defer s.Close()
	for _, body := range [][]byte{{0, 2, 0, 1, 'a', 0, 0}, {0, 0}, {0, 1, 0, 1, 'a', 0}} {
		if b := s.check(body); len(b) != 1 || b[0] != protocol.StatusInvalid {
			t.Fatal(b)
		}
	}
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "a"}}}
	b, _ := protocol.EncodeChecks(req)
	ds, err := protocol.DecodeDecisions(s.check(b), req.Checks)
	if err != nil || !ds[0].Allowed {
		t.Fatal("invalid request consumed tokens", ds, err)
	}
}
func TestDrainOverloadAndRemovedHTTPRoute(t *testing.T) {
	s, _ := New(Config{Rate: 1, Burst: 1})
	defer s.Close()
	for range cap(s.slots) {
		s.slots <- struct{}{}
	}
	if b := s.check([]byte{0, 1, 0, 1, 'a'}); len(b) != 1 || b[0] != protocol.StatusUnavailable {
		t.Fatal(b)
	}
	for range cap(s.slots) {
		<-s.slots
	}
	s.Drain()
	if b := s.check([]byte{0, 1, 0, 1, 'a'}); b[0] != protocol.StatusUnavailable {
		t.Fatal(b)
	}
	for _, method := range []string{"GET", "POST"} {
		for path, want := range map[string]int{"/healthz": 200, "/readyz": 503, "/v1/check": 404} {
			if method == "POST" && path != "/v1/check" {
				continue
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, httptest.NewRequest(method, path, nil))
			if w.Code != want {
				t.Fatalf("%s %s = %d", method, path, w.Code)
			}
		}
	}
}
func TestVersionMismatchDoesNotConsumeTokens(t *testing.T) {
	s, _ := New(Config{Rate: .001, Burst: 1})
	defer s.Close()
	peer := testtcp.NewServer(s.Serve)
	defer peer.Close()
	c, _ := testtcp.DialContext(context.Background(), "tcp", peer.URL[len("tcp://"):])
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	header := []byte{'L', 'M', 2, protocol.OpCheck, 0, 0, 0, 5}
	binary.BigEndian.PutUint32(header[4:], 5)
	if _, err := c.Write(header); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadFrame(c); err == nil {
		t.Fatal("accepted unsupported version")
	}
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "a"}}}
	b, _ := protocol.EncodeChecks(req)
	ds, err := protocol.DecodeDecisions(s.check(b), req.Checks)
	if err != nil || !ds[0].Allowed {
		t.Fatal(ds, err)
	}
}
func TestCloseInterruptsIdleAndPartialFrames(t *testing.T) {
	s, _ := New(Config{Rate: 1, Burst: 1})
	peer := testtcp.NewServer(s.Serve)
	defer peer.Close()
	c, _ := testtcp.DialContext(context.Background(), "tcp", peer.URL[len("tcp://"):])
	defer c.Close()
	_, _ = c.Write([]byte{'L'})
	done := make(chan struct{})
	go func() { _ = s.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close hung on partial frame")
	}
}
func BenchmarkHandlerBatch(b *testing.B) {
	s, _ := New(Config{Rate: 1e12, Burst: 1000000})
	defer s.Close()
	req := protocol.Request{Checks: make([]protocol.Check, 128)}
	for i := range req.Checks {
		req.Checks[i].ClientID = "tenant"
	}
	body, _ := protocol.EncodeChecks(req)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if reply := s.check(body); len(reply) < 3 || reply[0] != 0 {
			b.Fatal("failed")
		}
	}
	b.ReportMetric(float64(b.N)*128/b.Elapsed().Seconds(), "checks/s")
}

func TestConnectionCapAndConfiguration(t *testing.T) {
	for _, cfg := range []Config{{Rate: 1, Burst: 1, MaxConnections: -1}, {Rate: 1, Burst: 1, TLSCertFile: "certificate-only"}, {Rate: 1, Burst: 1, TLSKeyFile: "key-only"}} {
		if s, err := New(cfg); err == nil {
			_ = s.Close()
			t.Fatal("accepted invalid server configuration")
		}
	}
	s, err := New(Config{Rate: 1, Burst: 1, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	peer := testtcp.NewServer(s.Serve)
	defer peer.Close()
	addr := peer.URL[len("tcp://"):]
	c0, err := testtcp.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c0.Close()
	_ = exchange(t, c0, protocol.OpPing, nil)
	c1, err := testtcp.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	_ = c1.SetDeadline(time.Now().Add(time.Second))
	if _, err := protocol.ReadFrame(c1); err == nil {
		t.Fatal("excess connection accepted")
	}
	if s.Stats().Connections != 1 {
		t.Fatal("connection cap not enforced", s.Stats())
	}
	s.Drain()
	if f := exchange(t, c0, protocol.OpPing, nil); f.Payload[0] != protocol.StatusUnavailable {
		t.Fatal(f)
	}
}

func TestListenValidatesTLSBeforeBinding(t *testing.T) {
	_, err := Listen(Config{Limiter: "invalid-address", TLSCertFile: "missing-certificate", TLSKeyFile: "missing-key"})
	if !os.IsNotExist(err) {
		t.Fatal("listener binding ran before TLS validation", err)
	}
}
