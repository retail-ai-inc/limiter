package discovery

import (
	"fmt"
	"slices"
	"testing"
)

func TestRendezvousStableOrderAndAddition(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	reverse := slices.Clone(nodes)
	slices.Reverse(reverse)
	counts := map[string]int{}
	for i := range 10000 {
		id := fmt.Sprintf("tenant-%d", i)
		a, _ := Owner(id, nodes)
		b, _ := Owner(id, reverse)
		if a.ID != b.ID {
			t.Fatal("order-dependent owner")
		}
		counts[a.ID]++
		added, _ := Owner(id, append(slices.Clone(nodes), Node{ID: "d"}))
		if added.ID != a.ID && added.ID != "d" {
			t.Fatal("addition moved key between old owners")
		}
	}
	for id, n := range counts {
		if n < 2500 || n > 4200 {
			t.Fatalf("unbalanced %s=%d", id, n)
		}
	}
}

func TestConfigAndCanonicalEndpoints(t *testing.T) {
	for _, target := range []string{"", "localhost", "tcp://a:9090/path", "tcp://user@a:9090", "tcp://a:9090?q=1", "tcp://a:9090?", "tcp://a:0", "a:90000", "http://a:9090", "https://a:9090"} {
		if _, err := Endpoint(target); err == nil {
			t.Fatalf("accepted %q", target)
		}
	}
	a, _ := Endpoint("EXAMPLE:9090")
	b, _ := Endpoint("tcp://example:9090/")
	if a != b {
		t.Fatalf("different identities: %v %v", a, b)
	}
	if err := (Config{Type: "k8s", Targets: []string{"api/bean-limiter"}}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (Config{Type: "k8s", Targets: []string{"../bad/path"}}).Validate(); err == nil {
		t.Fatal("accepted invalid service target")
	}
}
