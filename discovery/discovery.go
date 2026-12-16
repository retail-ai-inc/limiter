// Package discovery supplies immutable membership snapshots to the client.
package discovery

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

type Config struct {
	Type    string   `json:"type"`
	Targets []string `json:"targets"`
	// Timeout is the SDK's per-check decision budget, not an API watch timeout.
	// It accepts Go duration strings; empty uses 5ms.
	Timeout string `json:"timeout,omitempty"`
}
type Node struct {
	ID  string
	URL string
}

// Provider snapshots must return promptly and remain immutable after publication.
// Close is idempotent; Snapshot must be safe to call concurrently with Close.
type Provider interface {
	Snapshot() []Node
	Close() error
}

func (c Config) Validate() error {
	if len(c.Targets) == 0 {
		return errors.New("discovery.targets must not be empty")
	}
	switch c.Type {
	case "static":
		for _, t := range c.Targets {
			if _, err := Endpoint(t); err != nil {
				return err
			}
		}
	case "k8s":
		for _, t := range c.Targets {
			p := strings.Split(t, "/")
			if len(p) != 2 || !validName(p[0]) || !validName(p[1]) {
				return fmt.Errorf("invalid k8s target %q: expected namespace/serviceName", t)
			}
		}
	default:
		return fmt.Errorf("unsupported discovery type %q", c.Type)
	}
	return nil
}

func validName(s string) bool {
	if len(s) == 0 || len(s) > 63 || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// Endpoint accepts host:port or an explicit tcp:// or tls:// endpoint for one instance.
func Endpoint(raw string) (Node, error) {
	if !strings.Contains(raw, "://") {
		raw = "tcp://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return Node{}, fmt.Errorf("invalid limiter endpoint: %w", err)
	}
	if (u.Scheme != "tcp" && u.Scheme != "tls") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") || u.Hostname() == "" {
		return Node{}, fmt.Errorf("invalid limiter endpoint %q", raw)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return Node{}, fmt.Errorf("endpoint %q requires a valid port", raw)
	}
	host := strings.ToLower(u.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	u.Host = net.JoinHostPort(host, strconv.Itoa(port))
	u.Path = ""
	u.RawPath = ""
	normalized := u.String()
	return Node{ID: normalized, URL: normalized}, nil
}

// Unique sorts nodes so address selection and hash ties do not depend on watch order.
func Unique(nodes []Node) []Node {
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].ID == nodes[j].ID {
			return nodes[i].URL < nodes[j].URL
		}
		return nodes[i].ID < nodes[j].ID
	})
	out := make([]Node, 0, len(nodes))
	for _, n := range nodes {
		if len(out) == 0 || out[len(out)-1].ID != n.ID {
			out = append(out, n)
		}
	}
	return out
}

// Owner uses deterministic rendezvous hashing; the same snapshot yields the same owner.
func Owner(key string, nodes []Node) (Node, bool) {
	var best Node
	var score uint64
	found := false
	for _, n := range nodes {
		h := uint64(14695981039346656037)
		for i := 0; i < len(key); i++ {
			h ^= uint64(key[i])
			h *= 1099511628211
		}
		h ^= 0
		h *= 1099511628211
		for i := 0; i < len(n.ID); i++ {
			h ^= uint64(n.ID[i])
			h *= 1099511628211
		}
		// Avalanche the FNV result, including for almost identical node names.
		h ^= h >> 33
		h *= 0xff51afd7ed558ccd
		h ^= h >> 33
		h *= 0xc4ceb9fe1a85ec53
		h ^= h >> 33
		if !found || h > score || (h == score && n.ID < best.ID) {
			best = n
			score = h
			found = true
		}
	}
	return best, found
}
