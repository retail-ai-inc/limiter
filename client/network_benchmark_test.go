package client

import (
	"context"
	"github.com/retail-ai-inc/limiter/internal/server"
	"net"
	"os"
	"testing"
	"time"
)

func BenchmarkSDKTCP(b *testing.B) {
	if os.Getenv("LIMITER_BENCH_TCP") != "1" {
		b.Skip("set LIMITER_BENCH_TCP=1 for real loopback TCP")
	}
	h, err := server.New(server.Config{Rate: 1e12, Burst: 1000000})
	if err != nil {
		b.Fatal(err)
	}
	defer h.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	go func() { _ = h.Serve(ln) }()
	c, err := New(configFor(ln.Addr().String()), WithRequestTimeout(time.Second))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	if d, err := c.Allow(context.Background(), "tenant"); err != nil || d.Source != Remote || !d.Allowed {
		b.Fatal(d, err)
	}
	before := h.Stats()
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d, err := c.Allow(context.Background(), "tenant")
			if err != nil || d.Source != Remote || !d.Allowed {
				b.Errorf("%v %v", d, err)
			}
		}
	})
	b.StopTimer()
	stats := c.Stats()
	if stats.LocalDecisions != 0 || stats.Errors != 0 || stats.RemoteDecisions != uint64(b.N)+1 {
		b.Fatalf("invalid benchmark: %+v", stats)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "checks/s")
	b.ReportMetric(float64(b.N)/float64(h.Stats().Batches-before.Batches), "checks/batch")
}
