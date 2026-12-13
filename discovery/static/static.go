// Package static discovers the exact configured instance addresses.
package static

import "github.com/retail-ai-inc/limiter/discovery"

type Provider struct{ nodes []discovery.Node }

func New(targets []string) (*Provider, error) {
	cfg := discovery.Config{Type: "static", Targets: targets}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	nodes := make([]discovery.Node, 0, len(targets))
	for _, t := range targets {
		n, err := discovery.Endpoint(t)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	return &Provider{nodes: discovery.Unique(nodes)}, nil
}
func (p *Provider) Snapshot() []discovery.Node { return p.nodes }
func (p *Provider) Close() error               { return nil }
