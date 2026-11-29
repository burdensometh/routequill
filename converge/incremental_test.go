package converge

import (
	"context"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"routequill/fib"
	"routequill/neighbor"
	"routequill/route"
	"routequill/spf"
)

// TestNodeReusesIncrementalSPFAcrossGenerations drives a running diamond
// through a lower-then-raise cost change and asserts the scheduler reports
// incremental calculations after the initial full run, the installed FIB
// settles, and each incremental result equals a fresh full calculation of the
// same view.
func TestNodeReusesIncrementalSPFAcrossGenerations(t *testing.T) {
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B", Prefixes: []neighbor.Prefix{
			{Network: netip.MustParsePrefix("198.51.100.0/24")}}}, {ID: "C"}},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 10, BToA: 10},
			{A: "A", B: "C", AToB: 10, BToA: 10},
			{A: "B", B: "C", AToB: 10, BToA: 10},
		}}
	base := shortDirectory(t)
	a := runNode(t, cfg, "A", base, Hooks{})
	runNode(t, cfg, "B", base, Hooks{})
	runNode(t, cfg, "C", base, Hooks{})
	flow := fib.Flow{Source: netip.MustParseAddr("192.0.2.7"), Destination: netip.MustParseAddr("198.51.100.7"),
		Protocol: 17}
	eventually(t, func() bool {
		state := a.Status()
		return state.Settled && state.InstalledRoutes == 1
	})
	if s := a.Status().Scheduler; s.Runs <= s.Incremental {
		t.Fatalf("at least the initial calculation must be a full run: %+v", s)
	}
	assertCalculationMatchesFull(t, a)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	for _, cost := range []uint32{1, 10} {
		rec, err := a.Change(ctx, LocalChange{Action: "cost", Peer: "B", Cost: cost})
		if err != nil || !rec.Advertised {
			t.Fatalf("cost change: %+v %v", rec, err)
		}
		// The graph view only moves forward, so waiting on a view floor cannot
		// be skipped by a later revision arriving first.
		eventually(t, func() bool {
			s := a.Status()
			return s.Settled && s.Installed.Source.View >= rec.Revision.View && s.Scheduler.Incremental >= 1
		})
		assertCalculationMatchesFull(t, a)
	}
	before, _ := a.Status().Scheduler, 0
	if before.Incremental < 2 {
		t.Fatalf("expected incremental calculations after both changes: %+v", before)
	}
	got, err := a.Lookup(flow)
	if err != nil || !got.Found || got.NextHop != "B" {
		t.Fatalf("installed route after raise: %+v %v", got, err)
	}
}

// assertCalculationMatchesFull compares the node's installed calculation with a
// freshly computed full SPF of the same graph view.
func assertCalculationMatchesFull(t *testing.T, n *Node) {
	t.Helper()
	calc := n.calculation.Load()
	if calc == nil {
		t.Fatal("no calculation installed")
	}
	g := n.Graph()
	full, err := spf.Calculate(g, n.id)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range g.Nodes() {
		if got, want := calc.Paths.ExplainPath(id), full.ExplainPath(id); !reflect.DeepEqual(got, want) {
			t.Fatalf("incremental path for %s differs:\n inc  %+v\n full %+v", id, got, want)
		}
	}
	fullDesired, err := route.Select(g, full)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fullDesired.Candidates(), calc.Desired.Candidates()) {
		t.Fatal("incremental route selection differs from full")
	}
}
