package converge

import (
	"context"
	"net/netip"
	"testing"

	"routequill/fib"
	"routequill/neighbor"
)

const (
	v2Prefix = "198.51.100.0/24"
	v1Prefix = "203.0.113.0/24"
)

func lowMigrationConfig() neighbor.Config {
	return neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"},
			{ID: "B"},
			{ID: "C"},
			{ID: "D", Prefixes: []neighbor.Prefix{
				{Network: netip.MustParsePrefix(v2Prefix), LowMigration: true},
				{Network: netip.MustParsePrefix(v1Prefix)},
			}},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 10, BToA: 10},
			{A: "A", B: "C", AToB: 10, BToA: 10},
			{A: "B", B: "D", AToB: 10, BToA: 10},
			{A: "C", B: "D", AToB: 10, BToA: 10},
		},
	}
}

func flowsFor(prefix string, count int) []fib.Flow {
	dst := netip.MustParsePrefix(prefix).Addr().Next()
	out := make([]fib.Flow, count)
	for i := range count {
		out[i] = fib.Flow{Source: netip.MustParseAddr("192.0.2.10"), Destination: dst,
			SourcePort: uint16(14000 + i), DestPort: 33434, Protocol: 17}
	}
	return out
}

func firstHops(t *testing.T, n *Node, flows []fib.Flow) map[uint16]neighbor.RouterID {
	t.Helper()
	out := make(map[uint16]neighbor.RouterID, len(flows))
	for _, f := range flows {
		d, err := n.Lookup(f)
		if err != nil || !d.Found {
			t.Fatalf("lookup %+v: %+v %v", f, d, err)
		}
		out[f.SourcePort] = d.NextHop
	}
	return out
}

func awaitHops(t *testing.T, n *Node, flows []fib.Flow, want map[neighbor.RouterID]bool) {
	t.Helper()
	eventually(t, func() bool {
		seen := map[neighbor.RouterID]bool{}
		for _, f := range flows {
			d, err := n.Lookup(f)
			if err != nil || !d.Found {
				return false
			}
			seen[d.NextHop] = true
		}
		if len(seen) != len(want) {
			return false
		}
		for hop := range want {
			if !seen[hop] {
				return false
			}
		}
		return true
	})
}

// TestLowMigrationAcrossRunningNodesAndRestart exercises the full data path:
// policy distribution via the fabric, installed v2 routes, the removal and
// addition guarantees, and identical choices after a process restart.
func TestLowMigrationAcrossRunningNodesAndRestart(t *testing.T) {
	cfg := lowMigrationConfig()
	base := shortDirectory(t)
	for _, id := range []neighbor.RouterID{"A", "B", "C", "D"} {
		runNode(t, cfg, id, base, Hooks{})
	}
	a := nodeFor(t, base, "A")

	v2Flows := flowsFor(v2Prefix, 80)
	v1Flows := flowsFor(v1Prefix, 40)
	awaitHops(t, a, v2Flows, map[neighbor.RouterID]bool{"B": true, "C": true})
	awaitHops(t, a, v1Flows, map[neighbor.RouterID]bool{"B": true, "C": true})

	// The installed image records the per-prefix policy and the image header
	// stays v1 so existing readers and captured v1 state remain valid.
	image := a.Installed()
	var v2Row, v1Row bool
	for _, route := range image.Routes {
		switch route.Prefix.String() {
		case v2Prefix:
			v2Row = route.HashVersion == fib.HashV2
		case v1Prefix:
			v1Row = route.HashVersion == 0
		}
	}
	if !v2Row || !v1Row || image.HashVersion != fib.HashV1 {
		t.Fatalf("policy not reflected in installed image: v2=%v v1=%v header=%d", v2Row, v1Row, image.HashVersion)
	}

	before := firstHops(t, a, v2Flows)
	v1Before := firstHops(t, a, v1Flows)

	// Remove the B–D first hop: flows already on healthy C must remain on C.
	ctx := context.Background()
	if _, err := nodeFor(t, base, "B").Change(ctx, LocalChange{Action: "down", Peer: "D"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		d, _ := a.Lookup(v2Flows[0])
		return d.Found && d.NextHop == "C"
	})
	for _, f := range v2Flows {
		if before[f.SourcePort] != "C" {
			continue
		}
		d, err := a.Lookup(f)
		if err != nil || d.NextHop != "C" {
			t.Fatalf("flow %d left surviving hop C: %+v %v", f.SourcePort, d, err)
		}
	}

	// Restart A from its durable directory and confirm the same installed
	// table yields the same choices once it reconverges on the reduced graph.
	restartNode(t, cfg, base, "A")
	a = nodeFor(t, base, "A")
	eventually(t, func() bool {
		d, _ := a.Lookup(v2Flows[0])
		return d.Found && d.NextHop == "C" && a.Status().Settled
	})
	for _, f := range v2Flows {
		want := before[f.SourcePort]
		if want == "B" {
			want = "C" // B–D was down before the restart; these flows moved once.
		}
		d, err := a.Lookup(f)
		if err != nil || d.NextHop != want {
			t.Fatalf("after restart flow %d = %s, want %s (%v)", f.SourcePort, d.NextHop, want, err)
		}
	}

	// Restore B–D. Original B-bound flows return to B while C flows stay put.
	if _, err := nodeFor(t, base, "B").Change(ctx, LocalChange{Action: "up", Peer: "D"}); err != nil {
		t.Fatal(err)
	}
	awaitHops(t, a, v2Flows, map[neighbor.RouterID]bool{"B": true, "C": true})
	for _, f := range v2Flows {
		d, err := a.Lookup(f)
		if err != nil || d.NextHop != before[f.SourcePort] {
			t.Fatalf("after restore flow %d = %s, want original %s (%v)",
				f.SourcePort, d.NextHop, before[f.SourcePort], err)
		}
	}

	// The v1 prefix must keep its independent modulo mapping throughout.
	for _, f := range v1Flows {
		d, err := a.Lookup(f)
		if err != nil || d.NextHop != v1Before[f.SourcePort] {
			t.Fatalf("v1 flow %d changed mapping: %+v %v", f.SourcePort, d, err)
		}
	}
}

// TestNewMemberActuallyReceivesTraffic brings up a third equal-cost branch and
// requires the newly added member to win a measurable share of a uniform flow
// sample on the low-migration prefix. E is configured from the start but its
// two adjacencies are administratively down, then enabled like a real rollout.
func TestNewMemberActuallyReceivesTraffic(t *testing.T) {
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"}, {ID: "B"}, {ID: "C"}, {ID: "E"},
			{ID: "D", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix(v2Prefix), LowMigration: true}}},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 10, BToA: 10},
			{A: "A", B: "C", AToB: 10, BToA: 10},
			{A: "A", B: "E", AToB: 10, BToA: 10},
			{A: "B", B: "D", AToB: 10, BToA: 10},
			{A: "C", B: "D", AToB: 10, BToA: 10},
			{A: "E", B: "D", AToB: 10, BToA: 10},
		},
	}
	base := shortDirectory(t)
	for _, id := range []neighbor.RouterID{"A", "B", "C", "D", "E"} {
		runNode(t, cfg, id, base, Hooks{})
	}
	a := nodeFor(t, base, "A")
	ctx := context.Background()
	// Keep the new branch out of the graph initially.
	if _, err := a.Change(ctx, LocalChange{Action: "down", Peer: "E"}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeFor(t, base, "E").Change(ctx, LocalChange{Action: "down", Peer: "D"}); err != nil {
		t.Fatal(err)
	}
	flows := flowsFor(v2Prefix, 120)
	awaitHops(t, a, flows, map[neighbor.RouterID]bool{"B": true, "C": true})
	before := firstHops(t, a, flows)

	// Enable the A–E–D branch: E joins the ECMP vector as a new first hop.
	if _, err := nodeFor(t, base, "E").Change(ctx, LocalChange{Action: "up", Peer: "D"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Change(ctx, LocalChange{Action: "up", Peer: "E"}); err != nil {
		t.Fatal(err)
	}
	awaitHops(t, a, flows, map[neighbor.RouterID]bool{"B": true, "C": true, "E": true})

	movedAway := 0
	for _, f := range flows {
		d, err := a.Lookup(f)
		if err != nil {
			t.Fatal(err)
		}
		switch d.NextHop {
		case before[f.SourcePort]:
		case "E":
			movedAway++
		default:
			t.Fatalf("adding E shuffled flow %d between old members %s -> %s",
				f.SourcePort, before[f.SourcePort], d.NextHop)
		}
	}
	if movedAway == 0 {
		t.Fatal("new member E received no traffic")
	}
	t.Logf("E attracted %d/%d flows (%.1f%%)", movedAway, len(flows), 100*float64(movedAway)/float64(len(flows)))
}

// nodeFor looks up a running node registered by runNode.
func nodeFor(t *testing.T, base string, id neighbor.RouterID) *Node {
	t.Helper()
	n, ok := runningNodes[nodeKey{base: base, id: id}]
	if !ok {
		t.Fatalf("node %s is not running in %s", id, base)
	}
	return n
}

type nodeKey struct {
	base string
	id   neighbor.RouterID
}

var runningNodes = map[nodeKey]*Node{}
