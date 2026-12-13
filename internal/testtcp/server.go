// Package testtcp exercises the real binary protocol over net.Pipe without a TCP listener.
package testtcp

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

var registry sync.Map
var sequence atomic.Uint64

type listener struct {
	incoming chan net.Conn
	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	conns    []net.Conn
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *listener) Addr() net.Addr { return &net.TCPAddr{Port: 9090} }
func (l *listener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, c := range l.conns {
			_ = c.Close()
		}
	})
	return nil
}

type Server struct {
	URL  string
	host string
	ln   *listener
	done chan struct{}
}

func NewServer(serve func(net.Listener) error) *Server {
	host := fmt.Sprintf("limiter-%d.test:9090", sequence.Add(1))
	l := &listener{incoming: make(chan net.Conn), done: make(chan struct{})}
	s := &Server{URL: "tcp://" + host, host: host, ln: l, done: make(chan struct{})}
	registry.Store(host, l)
	go func() { defer close(s.done); _ = serve(l) }()
	return s
}
func NewHandler(handler func(net.Conn)) *Server {
	return NewServer(func(l net.Listener) error {
		var wg sync.WaitGroup
		defer wg.Wait()
		for {
			c, err := l.Accept()
			if err != nil {
				return err
			}
			wg.Add(1)
			go func() { defer wg.Done(); defer c.Close(); handler(c) }()
		}
	})
}
func (s *Server) Close() { registry.Delete(s.host); _ = s.ln.Close(); <-s.done }
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	v, ok := registry.Load(address)
	if !ok {
		return nil, net.ErrClosed
	}
	l := v.(*listener)
	client, peer := net.Pipe()
	l.mu.Lock()
	select {
	case <-l.done:
		l.mu.Unlock()
		_ = client.Close()
		_ = peer.Close()
		return nil, net.ErrClosed
	default:
	}
	l.conns = append(l.conns, peer)
	l.mu.Unlock()
	select {
	case l.incoming <- peer:
		return client, nil
	case <-l.done:
		_ = client.Close()
		_ = peer.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = client.Close()
		_ = peer.Close()
		return nil, ctx.Err()
	}
}
