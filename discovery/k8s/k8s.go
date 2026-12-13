// Package k8s watches EndpointSlices using the in-cluster API and standard library.
// It deliberately does not require client-go, DNS discovery, or a gossip cluster.
package k8s

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/retail-ai-inc/limiter/discovery"
)

const accountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"

type snapshot struct{ nodes []discovery.Node }
type Provider struct {
	current            atomic.Pointer[snapshot]
	mu                 sync.Mutex
	sets               [][]discovery.Node
	cancel             context.CancelFunc
	wg                 sync.WaitGroup
	closeOnce          sync.Once
	http               *http.Client
	baseURL, tokenFile string
}

type endpointSlice struct {
	Metadata struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Ports []struct {
		Name     string `json:"name"`
		Port     *int   `json:"port"`
		Protocol string `json:"protocol"`
	} `json:"ports"`
	Endpoints []struct {
		Addresses  []string `json:"addresses"`
		Conditions struct {
			Ready       *bool `json:"ready"`
			Terminating *bool `json:"terminating"`
		} `json:"conditions"`
		TargetRef *struct {
			UID string `json:"uid"`
		} `json:"targetRef"`
	} `json:"endpoints"`
}
type sliceList struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Items []endpointSlice `json:"items"`
}

func New(ctx context.Context, targets []string) (*Provider, error) {
	if err := (discovery.Config{Type: "k8s", Targets: targets}).Validate(); err != nil {
		return nil, err
	}
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("k8s discovery requires in-cluster Kubernetes API configuration")
	}
	ca, err := os.ReadFile(accountDir + "ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid Kubernetes CA")
	}
	if _, err := os.ReadFile(accountDir + "token"); err != nil {
		return nil, err
	}
	return newProvider(ctx, targets, "https://"+net.JoinHostPort(host, port), accountDir+"token", &http.Client{Transport: apiTransport(pool)}), nil
}

func apiTransport(roots *x509.CertPool) *http.Transport {
	// Applications may wrap the global RoundTripper for logging or tracing.
	// A Kubernetes client still needs its own transport and cluster trust roots.
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: 90 * time.Second, ForceAttemptHTTP2: true}
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		transport = base.Clone()
	}
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	transport.ResponseHeaderTimeout = 10 * time.Second
	return transport
}

func newProvider(ctx context.Context, targets []string, baseURL, tokenFile string, h *http.Client) *Provider {
	ctx, cancel := context.WithCancel(ctx)
	p := &Provider{cancel: cancel, sets: make([][]discovery.Node, len(targets)), http: h, baseURL: baseURL, tokenFile: tokenFile}
	p.current.Store(&snapshot{})
	for i, t := range targets {
		p.wg.Add(1)
		go func() { defer p.wg.Done(); p.run(ctx, i, t) }()
	}
	return p
}
func (p *Provider) Snapshot() []discovery.Node { return p.current.Load().nodes }
func (p *Provider) Close() error {
	p.closeOnce.Do(func() { p.cancel(); p.wg.Wait(); p.http.CloseIdleConnections() })
	return nil
}

func nodesFor(s endpointSlice) []discovery.Node {
	var nodes []discovery.Node
	for _, port := range s.Ports {
		if port.Name != "limiter" || port.Port == nil || *port.Port < 1 || *port.Port > 65535 || (port.Protocol != "" && port.Protocol != "TCP") {
			continue
		}
		for _, e := range s.Endpoints {
			if (e.Conditions.Ready != nil && !*e.Conditions.Ready) || e.Conditions.Terminating != nil && *e.Conditions.Terminating {
				continue
			}
			addresses := slices.Clone(e.Addresses)
			slices.Sort(addresses)
			for _, address := range addresses {
				if net.ParseIP(address) == nil {
					continue
				}
				n := discovery.Node{URL: "tcp://" + net.JoinHostPort(address, strconv.Itoa(*port.Port))}
				n.ID = n.URL
				if e.TargetRef != nil && e.TargetRef.UID != "" {
					n.ID = e.TargetRef.UID + ":" + strconv.Itoa(*port.Port)
				}
				nodes = append(nodes, n)
			}
		}
	}
	return nodes
}

func (p *Provider) publish(index int, state map[string]endpointSlice) {
	var nodes []discovery.Node
	for _, s := range state {
		nodes = append(nodes, nodesFor(s)...)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sets[index] = nodes
	var all []discovery.Node
	for _, set := range p.sets {
		all = append(all, set...)
	}
	p.current.Store(&snapshot{nodes: discovery.Unique(all)})
}

func (p *Provider) get(ctx context.Context, path string, q url.Values) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", p.baseURL+path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	token, err := os.ReadFile(p.tokenFile)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("EndpointSlice API returned %d", resp.StatusCode)
	}
	return resp, nil
}

func (p *Provider) syncWatch(ctx context.Context, index int, target string) error {
	parts := strings.Split(target, "/")
	path := "/apis/discovery.k8s.io/v1/namespaces/" + parts[0] + "/endpointslices"
	query := url.Values{"labelSelector": {"kubernetes.io/service-name=" + parts[1]}}
	listCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	resp, err := p.get(listCtx, path, query)
	if err != nil {
		cancel()
		return err
	}
	var list sliceList
	err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&list)
	_ = resp.Body.Close()
	cancel()
	if err != nil {
		return err
	}
	state := make(map[string]endpointSlice, len(list.Items))
	for _, s := range list.Items {
		state[s.Metadata.Name] = s
	}
	p.publish(index, state)
	query.Set("watch", "true")
	query.Set("resourceVersion", list.Metadata.ResourceVersion)
	query.Set("timeoutSeconds", "30")
	query.Set("allowWatchBookmarks", "true")
	watchCtx, cancelWatch := context.WithTimeout(ctx, 40*time.Second)
	defer cancelWatch()
	resp, err = p.get(watchCtx, path, query)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	for {
		var event struct {
			Type   string        `json:"type"`
			Object endpointSlice `json:"object"`
		}
		if err := dec.Decode(&event); err != nil {
			return err
		}
		switch event.Type {
		case "ADDED", "MODIFIED":
			state[event.Object.Metadata.Name] = event.Object
			p.publish(index, state)
		case "DELETED":
			delete(state, event.Object.Metadata.Name)
			p.publish(index, state)
		case "BOOKMARK":
		case "ERROR":
			return errors.New("EndpointSlice watch error; relisting")
		default:
			return errors.New("unexpected EndpointSlice watch event")
		}
	}
}

func (p *Provider) run(ctx context.Context, index int, target string) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		_ = p.syncWatch(ctx, index, target)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > 5*time.Second {
			backoff = 100 * time.Millisecond
		}
		timer := time.NewTimer(backoff + time.Duration(rand.Int64N(int64(backoff))))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		backoff = min(5*time.Second, backoff*2)
	}
}
