package server

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/retail-ai-inc/limiter/internal/bucket"
	"github.com/retail-ai-inc/limiter/internal/socket"
	"github.com/retail-ai-inc/limiter/protocol"
)

type Config struct {
	ListenAddress  string  `json:"listenAddress"`
	AdminAddress   string  `json:"adminAddress"`
	TLSCertFile    string  `json:"tlsCertFile,omitempty"`
	TLSKeyFile     string  `json:"tlsKeyFile,omitempty"`
	MaxConnections int     `json:"maxConnections,omitempty"`
	Rate           float64 `json:"rate"`
	Burst          int     `json:"burst"`
}
type Stats struct{ Batches, Probes, Connections int64 }
type Server struct {
	store                     *bucket.Store
	ready                     atomic.Bool
	slots                     chan struct{}
	mu                        sync.Mutex
	listeners                 map[net.Listener]struct{}
	connections               map[net.Conn]struct{}
	closing                   bool
	wg                        sync.WaitGroup
	closeOnce                 sync.Once
	maxConnections            int
	batches, probes, accepted atomic.Int64
	mux                       *http.ServeMux
}

func New(cfg Config) (*Server, error) {
	if cfg.MaxConnections < 0 {
		return nil, errors.New("maxConnections must not be negative")
	}
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return nil, errors.New("both TLS certificate and key are required")
	}
	store, err := bucket.New(bucket.Config{Rate: cfg.Rate, Burst: cfg.Burst, InitialCapacity: 65536})
	if err != nil {
		return nil, err
	}
	maxConnections := cfg.MaxConnections
	if maxConnections == 0 {
		maxConnections = 4096
	}
	s := &Server{store: store, slots: make(chan struct{}, 256), maxConnections: maxConnections, listeners: make(map[net.Listener]struct{}), connections: make(map[net.Conn]struct{}), mux: http.NewServeMux()}
	s.ready.Store(true)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !s.ready.Load() {
			http.Error(w, "not ready", 503)
			return
		}
		w.WriteHeader(200)
	})
	return s, nil
}

// ServeHTTP exposes health probes only. There is no HTTP rate-limit check route.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }
func (s *Server) Drain()                                           { s.ready.Store(false) }
func (s *Server) Stats() Stats                                     { return Stats{s.batches.Load(), s.probes.Load(), s.accepted.Load()} }

// Listen validates TLS credentials before binding the data listener.
func Listen(cfg Config) (net.Listener, error) {
	var tlsConfig *tls.Config
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return nil, errors.New("both TLS certificate and key are required")
	}
	if cfg.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	ln, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		return nil, err
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig)
	}
	return ln, nil
}

// Serve owns ln. Close stops acceptance, closes idle and active sockets, joins all
// handlers, and only then closes the bucket store.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		_ = ln.Close()
		return net.ErrClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()
	defer func() { _ = ln.Close(); s.mu.Lock(); delete(s.listeners, ln); s.mu.Unlock() }()
	delay := time.Duration(0)
	for {
		c, err := ln.Accept()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Temporary() {
				if delay == 0 {
					delay = 5 * time.Millisecond
				} else {
					delay = min(2*delay, time.Second)
				}
				time.Sleep(delay)
				continue
			}
			return err
		}
		delay = 0
		s.mu.Lock()
		if s.closing || len(s.connections) >= s.maxConnections {
			s.mu.Unlock()
			socket.Close(c)
			continue
		}
		s.connections[c] = struct{}{}
		s.wg.Add(1)
		s.accepted.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer func() {
				socket.Close(c)
				s.mu.Lock()
				delete(s.connections, c)
				s.mu.Unlock()
			}()
			s.serveConn(c)
		}()
	}
}
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.Drain()
		s.mu.Lock()
		s.closing = true
		for ln := range s.listeners {
			_ = ln.Close()
		}
		for c := range s.connections {
			socket.Close(c)
		}
		s.mu.Unlock()
		s.wg.Wait()
		_ = s.store.Close()
	})
	return nil
}
func (s *Server) serveConn(c net.Conn) {
	for {
		if c.SetReadDeadline(time.Now().Add(60*time.Second)) != nil {
			return
		}
		frame, err := protocol.ReadFrame(c)
		if err != nil {
			return
		}
		var body []byte
		var op byte
		switch frame.Operation {
		case protocol.OpCheck:
			op = protocol.OpCheckReply
			body = s.check(frame.Payload)
		case protocol.OpPing:
			op = protocol.OpPingReply
			s.probes.Add(1)
			status := protocol.StatusOK
			if !s.ready.Load() {
				status = protocol.StatusUnavailable
			}
			body = []byte{status}
		default:
			return
		}
		if c.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil || protocol.WriteFrame(c, op, body) != nil {
			return
		}
	}
}
func (s *Server) check(body []byte) []byte {
	if !s.ready.Load() {
		return []byte{protocol.StatusUnavailable}
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return []byte{protocol.StatusUnavailable}
	}
	req, err := protocol.DecodeChecks(body)
	if err != nil {
		return []byte{protocol.StatusInvalid}
	}
	s.batches.Add(1)
	ds := make([]protocol.Decision, len(req.Checks))
	for i, c := range req.Checks {
		ds[i], err = s.store.Allow(c.ClientID)
		if err != nil {
			return []byte{protocol.StatusUnavailable}
		}
	}
	out, err := protocol.EncodeDecisions(ds)
	if err != nil {
		return []byte{protocol.StatusUnavailable}
	}
	return out
}
func HTTPServer(address string, handler http.Handler) *http.Server {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Server{Addr: address, Handler: handler, Protocols: protocols, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
}
