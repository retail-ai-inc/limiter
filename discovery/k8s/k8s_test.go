package k8s

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/retail-ai-inc/limiter/internal/testhttp"
)

const readySlice = `{"metadata":{"name":"slice-a","resourceVersion":"1"},"ports":[{"name":"limiter","port":9090,"protocol":"TCP"}],"endpoints":[{"addresses":["10.0.0.1"],"conditions":{"ready":true},"targetRef":{"uid":"pod-a"}}]}`

func waitFor(t *testing.T, check func() bool) {
	t.Helper()
	until := time.Now().Add(3 * time.Second)
	for time.Now().Before(until) {
		if check() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not converge")
}

func TestWatchUpdatesAndDeduplicates(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	change := make(chan struct{})
	var watching atomic.Bool
	s := testhttp.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing service-account authorization")
		}
		if r.URL.Path != "/apis/discovery.k8s.io/v1/namespaces/api/endpointslices" || r.URL.Query().Get("labelSelector") != "kubernetes.io/service-name=bean-limiter" {
			t.Error("incorrect discovery query")
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") != "true" {
			_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1"},"items":[` + readySlice + `,` + readySlice + `]}`))
			return
		}
		if r.URL.Query().Get("resourceVersion") != "1" {
			t.Error("watch missed list resourceVersion")
		}
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		watching.Store(true)
		select {
		case <-change:
		case <-r.Context().Done():
			return
		}
		var changed endpointSlice
		_ = json.Unmarshal([]byte(readySlice), &changed)
		no := false
		changed.Endpoints[0].Conditions.Ready = &no
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "MODIFIED", "object": changed})
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer s.Close()
	p := newProvider(context.Background(), []string{"api/bean-limiter"}, s.URL, tokenFile, testhttp.Client())
	defer p.Close()
	waitFor(t, func() bool { return len(p.Snapshot()) == 1 && watching.Load() })
	if p.Snapshot()[0].ID != "pod-a:9090" {
		t.Fatal(p.Snapshot())
	}
	close(change)
	waitFor(t, func() bool { return len(p.Snapshot()) == 0 })
}

func TestWatchFailureRetainsLastGoodMembership(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(file, []byte("token"), 0600)
	var failed atomic.Bool
	s := testhttp.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" || failed.Load() {
			failed.Store(true)
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1"},"items":[` + readySlice + `]}`))
	}))
	defer s.Close()
	p := newProvider(context.Background(), []string{"api/bean-limiter"}, s.URL, file, testhttp.Client())
	defer p.Close()
	waitFor(t, func() bool { return failed.Load() && len(p.Snapshot()) == 1 })
	time.Sleep(250 * time.Millisecond)
	if len(p.Snapshot()) != 1 {
		t.Fatal("API outage erased good membership")
	}
}

func TestEndpointEligibility(t *testing.T) {
	var s endpointSlice
	_ = json.Unmarshal([]byte(readySlice), &s)
	yes := true
	s.Endpoints[0].Conditions.Terminating = &yes
	if len(nodesFor(s)) != 0 {
		t.Fatal("selected terminating endpoint")
	}
	s.Endpoints[0].Conditions.Terminating = nil
	s.Ports[0].Name = "grpc"
	if len(nodesFor(s)) != 0 {
		t.Fatal("selected wrong port")
	}
}

func TestOmittedReadinessIsEligible(t *testing.T) {
	var s endpointSlice
	if err := json.Unmarshal([]byte(readySlice), &s); err != nil {
		t.Fatal(err)
	}
	s.Endpoints[0].Conditions.Ready = nil
	if len(nodesFor(s)) != 1 {
		t.Fatal("omitted readiness excluded a valid endpoint")
	}
	no := false
	s.Endpoints[0].Conditions.Ready = &no
	if len(nodesFor(s)) != 0 {
		t.Fatal("explicitly unready endpoint included")
	}
	s.Endpoints[0].Conditions.Ready = nil
	yes := true
	s.Endpoints[0].Conditions.Terminating = &yes
	if len(nodesFor(s)) != 0 {
		t.Fatal("terminating endpoint included")
	}
}

type wrappedTransport struct{ http.RoundTripper }

func TestAPITransportHandlesWrappedGlobalTransport(t *testing.T) {
	previous := http.DefaultTransport
	http.DefaultTransport = wrappedTransport{previous}
	defer func() { http.DefaultTransport = previous }()
	roots := x509.NewCertPool()
	tr := apiTransport(roots)
	defer tr.CloseIdleConnections()
	if tr.TLSClientConfig.RootCAs != roots || tr.ResponseHeaderTimeout != 10*time.Second {
		t.Fatal("lost Kubernetes trust or timeout settings")
	}
}
