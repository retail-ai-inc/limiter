// Package client is the framework-independent TCP binary rate-limiter SDK.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
	"github.com/retail-ai-inc/limiter/internal/bucket"
	"github.com/retail-ai-inc/limiter/protocol"
)

var (
	ErrClosed          = errors.New("limiter client closed")
	ErrInvalidClientID = errors.New("invalid clientId")
	ErrUnavailable     = errors.New("limiter unavailable")
	ErrProtocol        = errors.New("invalid limiter response")
	ErrRejectedRequest = errors.New("limiter rejected request")
)

type Config struct {
	On    bool    `json:"on"`
	Rate  float64 `json:"rate"`
	Burst int     `json:"burst"`
	// RequestTimeout is a Go duration string, such as "10ms". Empty uses 5ms.
	RequestTimeout string           `json:"requestTimeout,omitempty"`
	Discovery      discovery.Config `json:"discovery"`
	LocalFallback  struct {
		MaxPossibleReplicas int `json:"maxPossibleReplicas"`
	} `json:"localFallback"`
}

func (c Config) Validate() error {
	_, err := c.validate()
	return err
}

func (c Config) validate() (time.Duration, error) {
	if err := bucket.ValidatePolicy(c.Rate, c.Burst); err != nil {
		return 0, err
	}
	if c.LocalFallback.MaxPossibleReplicas <= 0 {
		return 0, errors.New("localFallback.maxPossibleReplicas must be positive")
	}
	if c.Rate/float64(c.LocalFallback.MaxPossibleReplicas) == 0 {
		return 0, errors.New("local fallback rate underflows")
	}
	timeout := 5 * time.Millisecond
	if c.RequestTimeout != "" {
		var err error
		timeout, err = time.ParseDuration(c.RequestTimeout)
		if err != nil {
			return 0, fmt.Errorf("invalid requestTimeout: %w", err)
		}
		if timeout <= 0 {
			return 0, errors.New("requestTimeout must be positive")
		}
	}
	return timeout, c.Discovery.Validate()
}

type Source string

const (
	Remote        Source = "remote"
	LocalFallback Source = "localFallback"
)

type Decision struct {
	protocol.Decision
	Source Source
}

// Admitter is implemented by Client and can be faked by framework adapters.
type Admitter interface {
	Allow(context.Context, string) (Decision, error)
}

type options struct {
	dial               DialContextFunc
	tlsConfig          *tls.Config
	provider           discovery.Provider
	timeout, batchWait time.Duration
	maxEntries         int
}
type Option func(*options)

// DialContextFunc establishes a TCP connection. It must honor context cancellation.
type DialContextFunc func(context.Context, string, string) (net.Conn, error)

// WithDialContext supplies connection establishment, for example a custom resolver.
// The SDK owns and closes the returned connections. TLS wrapping remains SDK-owned.
func WithDialContext(d DialContextFunc) Option { return func(o *options) { o.dial = d } }

// WithTLSConfig configures certificate verification for tls:// endpoints.
// The SDK clones this configuration and derives ServerName from each endpoint.
func WithTLSConfig(c *tls.Config) Option {
	return func(o *options) {
		if c != nil {
			o.tlsConfig = c.Clone()
		}
	}
}

// WithProvider transfers provider lifecycle ownership to the new Client.
func WithProvider(p discovery.Provider) Option { return func(o *options) { o.provider = p } }

// WithRequestTimeout overrides Config.RequestTimeout (default 5ms) in code.
func WithRequestTimeout(d time.Duration) Option { return func(o *options) { o.timeout = d } }
func WithBatchWait(d time.Duration) Option      { return func(o *options) { o.batchWait = d } }

// WithFallbackCapacity changes the hard local entry cap; active buckets are never evicted.
func WithFallbackCapacity(n int) Option { return func(o *options) { o.maxEntries = n } }
