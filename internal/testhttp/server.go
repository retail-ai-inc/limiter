// Package testhttp provides real HTTP/1.1 over net.Pipe, without listening on TCP.
// It is test infrastructure; benchmarks using it exclude physical network latency.
package testhttp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
)

var registry sync.Map
var sequence atomic.Uint64

type listener struct {
	connections chan net.Conn
	done        chan struct{}
	once        sync.Once
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.connections:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *listener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *listener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9090} }

type Server struct {
	URL      string
	host     string
	listener *listener
	server   *http.Server
	done     chan struct{}
	once     sync.Once
}

func NewServer(h http.Handler) *Server {
	host := fmt.Sprintf("limiter-%d.test:9090", sequence.Add(1))
	l := &listener{connections: make(chan net.Conn), done: make(chan struct{})}
	s := &Server{URL: "http://" + host, host: host, listener: l, server: &http.Server{Handler: h}, done: make(chan struct{})}
	registry.Store(host, l)
	go func() { defer close(s.done); _ = s.server.Serve(l) }()
	return s
}
func (s *Server) Close() {
	s.once.Do(func() { registry.Delete(s.host); _ = s.server.Close(); <-s.done })
}

func Client() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.MaxIdleConns = 128
	t.MaxIdleConnsPerHost = 16
	t.MaxConnsPerHost = 16
	t.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		value, ok := registry.Load(address)
		if !ok {
			return nil, errors.New("in-memory HTTP endpoint unavailable")
		}
		l := value.(*listener)
		client, server := net.Pipe()
		select {
		case l.connections <- server:
			return client, nil
		case <-l.done:
			_ = client.Close()
			_ = server.Close()
			return nil, net.ErrClosed
		case <-ctx.Done():
			_ = client.Close()
			_ = server.Close()
			return nil, ctx.Err()
		}
	}
	return &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
