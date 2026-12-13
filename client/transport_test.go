package client

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/internal/server"
	"github.com/retail-ai-inc/limiter/internal/testtcp"
	"github.com/retail-ai-inc/limiter/protocol"
)

func TestAmbiguousFailureNeverReplaysAndReconnects(t *testing.T) {
	for _, stage := range []string{"no-reply", "partial-header", "partial-body"} {
		t.Run(stage, func(t *testing.T) {
			var requests, connections atomic.Int64
			s := testtcp.NewHandler(func(c net.Conn) {
				connections.Add(1)
				for {
					f, err := protocol.ReadFrame(c)
					if err != nil {
						return
					}
					n := requests.Add(1)
					if n == 1 {
						switch stage {
						case "partial-header":
							_, _ = c.Write([]byte{'L', 'M'})
						case "partial-body":
							_, _ = c.Write([]byte{'L', 'M', 1, 0x81, 0, 0, 0, 9, 0})
						}
						return
					}
					req, _ := protocol.DecodeChecks(f.Payload)
					ds := make([]protocol.Decision, len(req.Checks))
					for i, v := range req.Checks {
						ds[i] = protocol.Decision{ClientID: v.ClientID, Allowed: true}
					}
					body, _ := protocol.EncodeDecisions(ds)
					if protocol.WriteFrame(c, protocol.OpCheckReply, body) != nil {
						return
					}
				}
			})
			defer s.Close()
			c := newTestClient(t, configFor(s.URL), WithBatchWait(0))
			d, err := c.Allow(context.Background(), "a")
			if err != nil || d.Source != LocalFallback {
				t.Fatal(d, err)
			}
			if requests.Load() != 1 {
				t.Fatal("ambiguous batch replayed", requests.Load())
			}
			d, err = c.Allow(context.Background(), "b")
			if err != nil || d.Source != Remote {
				t.Fatal(d, err)
			}
			// Reuse the replacement connection for subsequent sequential calls.
			for range 20 {
				if d, err := c.Allow(context.Background(), "b"); err != nil || d.Source != Remote {
					t.Fatal(d, err)
				}
			}
			if connections.Load() != 2 {
				t.Fatalf("connection pool did not reuse: %d", connections.Load())
			}
		})
	}
}
func TestBadVersionAndOperationDoNotFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    []byte
	}{
		{"version", []byte{'L', 'M', 2, 0x81, 0, 0, 0, 0}},
		{"magic", []byte{'H', 'T', 1, 0x81, 0, 0, 0, 0}},
		{"operation", []byte{'L', 'M', 1, 0x82, 0, 0, 0, 1, 0}},
		{"oversized", []byte{'L', 'M', 1, 0x81, 255, 255, 255, 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testtcp.NewHandler(func(c net.Conn) { _, _ = protocol.ReadFrame(c); _, _ = c.Write(tc.h) })
			defer s.Close()
			c := newTestClient(t, configFor(s.URL))
			if _, err := c.Allow(context.Background(), "a"); !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
			if c.Stats().LocalDecisions != 0 {
				t.Fatal("bad protocol used fallback")
			}
		})
	}
}
func TestBodyReadDeadlineUsesFallback(t *testing.T) {
	s := testtcp.NewHandler(func(c net.Conn) {
		_, _ = protocol.ReadFrame(c)
		_, _ = c.Write([]byte{'L', 'M', 1, 0x81, 0, 0, 0, 9, 0})
		var b [1]byte
		_, _ = c.Read(b[:])
	})
	defer s.Close()
	c := newTestClient(t, configFor(s.URL), WithRequestTimeout(20*time.Millisecond))
	d, err := c.Allow(context.Background(), "a")
	if err != nil || d.Source != LocalFallback {
		t.Fatal(d, err)
	}
	time.Sleep(10 * time.Millisecond)
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, w := range c.workers {
		w.mu.Lock()
		failures := w.failures
		w.mu.Unlock()
		if failures != 1 {
			t.Fatal("read failure not counted", failures)
		}
	}
}
func TestCloseInterruptsInFlightLongBudget(t *testing.T) {
	started := make(chan struct{})
	s := testtcp.NewHandler(func(c net.Conn) { _, _ = protocol.ReadFrame(c); close(started); _, _ = io.Copy(io.Discard, c) })
	defer s.Close()
	c := newTestClient(t, configFor(s.URL), WithRequestTimeout(time.Minute), WithBatchWait(0))
	done := make(chan error, 1)
	go func() { _, err := c.Allow(context.Background(), "a"); done <- err }()
	<-started
	closed := make(chan struct{})
	go func() { _ = c.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close blocked on socket")
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Allow blocked after Close")
	}
}
func TestRetiredOwnerClosesConnections(t *testing.T) {
	_, s0 := startServer(t, 100, 10)
	_, s1 := startServer(t, 100, 10)
	n0, _ := discovery.Endpoint(s0.URL)
	n1, _ := discovery.Endpoint(s1.URL)
	nodes := []discovery.Node{n0}
	p := &changingProvider{}
	p.current.Store(&nodes)
	c := newTestClient(t, configFor(s0.URL), WithProvider(p))
	if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
		t.Fatal(d, err)
	}
	c.mu.RLock()
	old := c.workers[n0]
	c.mu.RUnlock()
	updated := []discovery.Node{n1}
	p.current.Store(&updated)
	if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
		t.Fatal(d, err)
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
	t.Fatal("retired pool stayed open")
}
func testCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "limiter test"}, DNSNames: []string{"*.test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}
func TestTLSBinaryTransportVerifiesPeer(t *testing.T) {
	cert, roots := testCertificate(t)
	h, err := server.New(server.Config{Rate: 100, Burst: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	peer := testtcp.NewServer(func(l net.Listener) error {
		return h.Serve(tls.NewListener(l, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
	})
	defer peer.Close()
	target := strings.Replace(peer.URL, "tcp://", "tls://", 1)
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	c := newTestClient(t, configFor(target), WithTLSConfig(cfg))
	cfg.ServerName = "mutated.invalid"
	d, err := c.Allow(context.Background(), "a")
	if err != nil || d.Source != Remote || !d.Allowed {
		t.Fatal(d, err)
	}
	bad := newTestClient(t, configFor(target), WithTLSConfig(&tls.Config{RootCAs: roots, ServerName: "wrong.invalid", MinVersion: tls.VersionTLS12}))
	d, err = bad.Allow(context.Background(), "a")
	if err != nil || d.Source != LocalFallback {
		t.Fatal("TLS identity verification failed", d, err)
	}
}

func TestPoolBoundsConcurrencyAndCloseWakesWaiters(t *testing.T) {
	var connections atomic.Int64
	s := testtcp.NewHandler(func(c net.Conn) {
		connections.Add(1)
		_, _ = protocol.ReadFrame(c)
		_, _ = io.Copy(io.Discard, c)
	})
	defer s.Close()
	c := newTestClient(t, configFor(s.URL))
	n, _ := discovery.Endpoint(s.URL)
	pool := newConnectionPool(c.opts, n)
	defer pool.close()
	req := protocol.Request{Checks: []protocol.Check{{ClientID: "a"}}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	results := make(chan error, 8)
	for range 8 {
		go func() { _, err := pool.check(ctx, req); results <- err }()
	}
	until := time.Now().Add(time.Second)
	for connections.Load() != 8 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if connections.Load() != 8 {
		t.Fatal("connections", connections.Load())
	}
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if _, err := pool.check(short, req); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if connections.Load() != 8 {
		t.Fatal("pool exceeded limit", connections.Load())
	}
	pool.close()
	for range 8 {
		select {
		case err := <-results:
			if !errors.Is(err, ErrUnavailable) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close left an exchange blocked")
		}
	}
}

func TestInvalidIDsAndCanceledCallsDoNotDial(t *testing.T) {
	var dials atomic.Int64
	c := newTestClient(t, configFor("limiter.test:9090"), WithDialContext(func(context.Context, string, string) (net.Conn, error) { dials.Add(1); return nil, net.ErrClosed }))
	for _, id := range []string{"", " \t", strings.Repeat("a", protocol.MaxClientIDBytes+1), string([]byte{255})} {
		if _, err := c.Allow(context.Background(), id); !errors.Is(err, ErrInvalidClientID) {
			t.Fatal(id, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Allow(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if dials.Load() != 0 || c.Stats() != (Stats{}) {
		t.Fatal("invalid or canceled call reached the transport", dials.Load(), c.Stats())
	}
}

func TestTLSCloseDoesNotWaitForPeerToReadCloseNotify(t *testing.T) {
	cert, roots := testCertificate(t)
	release := make(chan struct{})
	s := testtcp.NewHandler(func(raw net.Conn) {
		peer := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
		f, err := protocol.ReadFrame(peer)
		if err != nil {
			return
		}
		req, err := protocol.DecodeChecks(f.Payload)
		if err != nil {
			return
		}
		ds := make([]protocol.Decision, len(req.Checks))
		for i, c := range req.Checks {
			ds[i] = protocol.Decision{ClientID: c.ClientID, Allowed: true}
		}
		body, _ := protocol.EncodeDecisions(ds)
		if protocol.WriteFrame(peer, protocol.OpCheckReply, body) != nil {
			return
		}
		// Deliberately stop reading the connection after the successful reply.
		<-release
	})
	defer s.Close()
	defer close(release)
	c := newTestClient(t, configFor(strings.Replace(s.URL, "tcp://", "tls://", 1)), WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}))
	if d, err := c.Allow(context.Background(), "a"); err != nil || d.Source != Remote {
		t.Fatal(d, err)
	}
	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("TLS Close waited for a non-reading peer")
	}
}
