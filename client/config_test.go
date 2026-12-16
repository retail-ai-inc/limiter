package client

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/internal/testtcp"
)

func TestDiscoveryTimeoutConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, jsonValue string
		opts            []Option
		want            time.Duration
		wantErr         bool
	}{
		{name: "omitted", want: 5 * time.Millisecond},
		{name: "empty", jsonValue: `""`, want: 5 * time.Millisecond},
		{name: "configured", jsonValue: `"17ms"`, want: 17 * time.Millisecond},
		{name: "fractional", jsonValue: `"1.5ms"`, want: 1500 * time.Microsecond},
		{name: "option overrides config", jsonValue: `"17ms"`, opts: []Option{WithRequestTimeout(25 * time.Millisecond)}, want: 25 * time.Millisecond},
		{name: "option overrides default", opts: []Option{WithRequestTimeout(time.Second)}, want: time.Second},
		{name: "malformed", jsonValue: `"tomorrow"`, wantErr: true},
		{name: "missing unit", jsonValue: `"10"`, wantErr: true},
		{name: "zero", jsonValue: `"0s"`, wantErr: true},
		{name: "negative", jsonValue: `"-1ms"`, wantErr: true},
		{name: "overflow", jsonValue: `"999999999999h"`, wantErr: true},
		{name: "numeric JSON", jsonValue: `10`, wantErr: true},
		{name: "equal to batch wait", jsonValue: `"250us"`, wantErr: true},
		{name: "below batch wait", jsonValue: `"100us"`, wantErr: true},
		{name: "custom batch wait", jsonValue: `"100us"`, opts: []Option{WithBatchWait(0)}, want: 100 * time.Microsecond},
		{name: "invalid option", jsonValue: `"17ms"`, opts: []Option{WithRequestTimeout(0)}, wantErr: true},
		{name: "option cannot hide invalid config", jsonValue: `"0s"`, opts: []Option{WithRequestTimeout(time.Second)}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"rate":100,"burst":20,"discovery":{"type":"static","targets":["127.0.0.1:9090"]`
			if tc.jsonValue != "" {
				body += `,"timeout":` + tc.jsonValue
			}
			body += `},"localFallback":{"maxPossibleReplicas":4}}`
			var cfg Config
			if err := json.Unmarshal([]byte(body), &cfg); err != nil {
				if !tc.wantErr {
					t.Fatal(err)
				}
				return
			}
			c, err := New(cfg, tc.opts...)
			if c != nil {
				t.Cleanup(func() { _ = c.Close() })
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("New() error=%v, wantErr=%v", err, tc.wantErr)
			}
			if err == nil && c.opts.timeout != tc.want {
				t.Fatalf("budget=%s, want=%s", c.opts.timeout, tc.want)
			}
		})
	}
}

func TestConfiguredBudgetAllowsRemoteDecisionBeyondDefaultWait(t *testing.T) {
	h, peer := startServer(t, 1000, 100)
	cfg := configFor(peer.URL)
	cfg.Discovery.Timeout = "1s"
	c, err := New(cfg, WithBatchWait(20*time.Millisecond), WithDialContext(testtcp.DialContext))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	d, err := c.Allow(context.Background(), "tenant")
	if err != nil || d.Source != Remote || !d.Allowed || h.Stats().Batches != 1 {
		t.Fatal("configured budget did not allow the delayed remote check", d, err, h.Stats())
	}
}
