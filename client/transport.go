package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sync"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/internal/socket"
	"github.com/retail-ai-inc/limiter/protocol"
)

type pooledConn struct {
	conn      net.Conn
	idleSince time.Time
}

// An expired local budget before I/O says nothing about the owner's health.
var errUnsentDeadline = errors.New("deadline expired before socket I/O")
var errOwnerUnavailable = errors.New("owner rejected check as unavailable")

func unsentContextError(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			err = context.DeadlineExceeded
		}
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w: %w", ErrUnavailable, errUnsentDeadline, err)
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

// Each owner has eight long-lived sockets and one in-flight batch per socket.
// A failed or ambiguous exchange is never replayed, even on a fresh socket.
type connectionPool struct {
	opts     options
	endpoint string
	slots    chan struct{}
	idle     chan pooledConn
	done     chan struct{}
	mu       sync.Mutex
	all      map[net.Conn]struct{}
	closed   bool
}

func newConnectionPool(o options, n discovery.Node) *connectionPool {
	p := &connectionPool{opts: o, endpoint: n.URL, slots: make(chan struct{}, 8), idle: make(chan pooledConn, 8), done: make(chan struct{}), all: make(map[net.Conn]struct{})}
	return p
}
func (p *connectionPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	close(p.done)
	for c := range p.all {
		socket.Close(c)
		delete(p.all, c)
	}
}
func (p *connectionPool) discard(c net.Conn) {
	socket.Close(c)
	p.mu.Lock()
	delete(p.all, c)
	p.mu.Unlock()
}
func (p *connectionPool) dial(ctx context.Context) (net.Conn, error) {
	n, err := discovery.Endpoint(p.endpoint)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrProtocol, err)
	}
	u, _ := url.Parse(n.URL)
	c, err := p.opts.dial(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	if u.Scheme == "tls" {
		cfg := p.opts.tlsConfig
		if cfg == nil {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
		} else {
			cfg = cfg.Clone()
		}
		if cfg.ServerName == "" {
			cfg.ServerName = u.Hostname()
		}
		tc := tls.Client(c, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			socket.Close(c)
			return nil, err
		}
		c = tc
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		socket.Close(c)
		return nil, ErrUnavailable
	}
	p.all[c] = struct{}{}
	return c, nil
}
func (p *connectionPool) exchange(ctx context.Context, op byte, body []byte, validate func([]byte) error) (err error) {
	select {
	case p.slots <- struct{}{}:
	case <-p.done:
		return ErrUnavailable
	case <-ctx.Done():
		return unsentContextError(ctx)
	}
	defer func() { <-p.slots }()
	var slot pooledConn
	// A request that expires before touching the socket must not evict an
	// otherwise healthy connection and force the next request to dial again.
	untouched := true
	select {
	case slot = <-p.idle:
	default:
	}
	defer func() {
		if slot.conn != nil {
			if err != nil && !untouched {
				p.discard(slot.conn)
			} else {
				if err == nil {
					slot.idleSince = time.Now()
				}
				p.idle <- slot
			}
		}
	}()
	select {
	case <-p.done:
		untouched = false
		return ErrUnavailable
	default:
	}
	if err := unsentContextError(ctx); err != nil {
		return err
	}
	if slot.conn != nil && time.Since(slot.idleSince) > 55*time.Second {
		p.discard(slot.conn)
		slot.conn = nil
	}
	if slot.conn == nil {
		slot.conn, err = p.dial(ctx)
		if err != nil {
			return transportError(err)
		}
		slot.idleSince = time.Now()
	}
	if err := unsentContextError(ctx); err != nil {
		return err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return fmt.Errorf("%w: missing deadline", ErrProtocol)
	}
	untouched = false
	if err = slot.conn.SetDeadline(deadline); err != nil {
		return transportError(err)
	}
	if err = protocol.WriteFrame(slot.conn, op, body); err != nil {
		return transportError(err)
	}
	reply, err := protocol.ReadFrame(slot.conn)
	if err != nil {
		return transportError(err)
	}
	if reply.Operation != op|0x80 {
		return ErrProtocol
	}
	if len(reply.Payload) == 1 {
		switch reply.Payload[0] {
		case protocol.StatusUnavailable:
			return fmt.Errorf("%w: %w", ErrUnavailable, errOwnerUnavailable)
		case protocol.StatusInvalid:
			return ErrRejectedRequest
		}
	}
	return validate(reply.Payload)
}
func transportError(err error) error {
	if errors.Is(err, ErrProtocol) || errors.Is(err, protocol.ErrFrame) || errors.Is(err, protocol.ErrVersion) {
		return fmt.Errorf("%w: %w", ErrProtocol, err)
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}
func (p *connectionPool) check(ctx context.Context, req protocol.Request) ([]protocol.Decision, error) {
	body, err := protocol.EncodeChecks(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProtocol, err)
	}
	var ds []protocol.Decision
	err = p.exchange(ctx, protocol.OpCheck, body, func(b []byte) error {
		var err error
		ds, err = protocol.DecodeDecisions(b, req.Checks)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrProtocol, err)
		}
		return nil
	})
	return ds, err
}
func (p *connectionPool) ping(ctx context.Context) error {
	return p.exchange(ctx, protocol.OpPing, nil, func(b []byte) error {
		if len(b) != 1 || b[0] != protocol.StatusOK {
			return ErrProtocol
		}
		return nil
	})
}
