package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/retail-ai-inc/limiter/internal/server"
)

func run() error {
	path := flag.String("config", "env.json", "server configuration file")
	flag.Parse()
	f, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer f.Close()
	var cfg server.Config
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("expected one configuration object")
	}
	if cfg.ListenAddress == "" {
		cfg.ListenAddress = ":9090"
	}
	handler, err := server.New(cfg)
	if err != nil {
		return err
	}
	defer handler.Close()
	if cfg.AdminAddress == "" {
		cfg.AdminAddress = ":9091"
	}
	// Bind and validate both listeners before exposing readiness or starting
	// goroutines. Startup failure must release the other listener as well.
	data, err := server.Listen(cfg)
	if err != nil {
		return err
	}
	defer data.Close()
	admin, err := net.Listen("tcp", cfg.AdminAddress)
	if err != nil {
		return err
	}
	defer admin.Close()
	srv := server.HTTPServer(cfg.AdminAddress, handler)
	defer srv.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 2)
	go func() { errCh <- handler.Serve(data) }()
	go func() { errCh <- srv.Serve(admin) }()
	log.Printf("limiter TCP binary v1 on %s, health probes on %s", data.Addr(), admin.Addr())
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		handler.Drain()
		_ = handler.Close()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
			return fmt.Errorf("shutdown: %w", err)
		}
		return nil
	}
}

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
