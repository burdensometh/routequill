package neighbor

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRouterSummarizeOption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "topology.json")
	raw := `{
	  "version": 1,
	  "hello_ms": 60,
	  "hold_ms": 360,
	  "refresh_ms": 1800,
	  "lifetime_ms": 7200,
	  "routers": [
	    {"id": "A", "prefixes": [], "summarize": true},
	    {"id": "B", "prefixes": [{"network": "198.51.100.0/24", "cost": 0}]}
	  ],
	  "links": [{"a": "A", "b": "B", "a_to_b": 10, "b_to_a": 10}]
	}`
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := cfg.Router("A")
	if !ok || !a.Summarize {
		t.Fatalf("router A lost its summarize option: %+v", a)
	}
	b, ok := cfg.Router("B")
	if !ok || b.Summarize {
		t.Fatalf("router B must default to no summarization: %+v", b)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestRouterWithoutSummarizeOptionRoundTrips(t *testing.T) {
	cfg := Config{Version: 1, HelloMS: 60, HoldMS: 360, RefreshMS: 1800, LifetimeMS: 7200,
		Routers: []Router{{ID: "A"}}, Links: nil}
	out, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "summarize") {
		t.Fatalf("default router gained a summarize key: %s", out)
	}
}
