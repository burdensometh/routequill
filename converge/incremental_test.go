package converge

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"routequill/fib"
	"routequill/neighbor"
)

func waitSettled(t *testing.T, n *Node) {
	t.Helper()
	eventually(t, func() bool { return n.Status().Settled })
}

func TestPrefixBurstReusesSPFAndEdgeChangeRecalculates(t *testing.T) {
	dir := shortDirectory(t)
	network := func(i int) netip.Prefix {
		return netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 8), byte(i), 0}), 24)
	}
	const total = 300
	var prefixes []neighbor.Prefix
	for i := range total {
		prefixes = append(prefixes, neighbor.Prefix{Network: network(i), Cost: uint32(1 + i%4)})
	}
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"},
			{ID: "B", Prefixes: prefixes},
		},
		Links: []neighbor.Link{{A: "A", B: "B", AToB: 5, BToA: 5}},
	}
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	waitSettled(t, a)
	waitSettled(t, b)
	eventually(t, func() bool { return a.Status().InstalledRoutes == total })
	if routes := a.Status().InstalledRoutes; routes != total {
		t.Fatalf("installed %d routes, want %d", routes, total)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// A small burst of prefix metric changes must converge via reused SPF
	// results. Periodic local refreshes can still produce a cold run, so the
	// guarantee is that each prefix-only revision increments the reuse counter.
	before := a.Status().Scheduler
	for i := 0; i < 8; i++ {
		if _, err := b.Change(ctx, LocalChange{
			Action: "announce", Network: network(i), Cost: uint32(20 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool {
		state := a.Status()
		return state.Settled && state.Source == state.Installed.Source &&
			state.Scheduler.SPFReused > before.SPFReused
	})
	afterPrefix := a.Status().Scheduler
	if afterPrefix.SPFReused <= before.SPFReused {
		t.Fatalf("prefix burst did not reuse SPF: before=%+v after=%+v", before, afterPrefix)
	}
	// The changed route must reflect the new announcement cost (path cost 5).
	flow := fib.Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: network(0).Addr().Next(), Protocol: 17}
	decision, err := a.Lookup(flow)
	if err != nil || !decision.Found || decision.Metric != 5+20 {
		t.Fatalf("changed prefix route wrong: %+v %v", decision, err)
	}
	// An untouched prefix keeps its original cost-based metric.
	flowUntouched := fib.Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: network(100).Addr().Next(), Protocol: 17}
	untouched, err := a.Lookup(flowUntouched)
	if err != nil || !untouched.Found || untouched.Metric != 5+uint64(1+100%4) {
		t.Fatalf("untouched prefix changed: %+v %v", untouched, err)
	}

	// A directed edge cost change must force a real SPF even though the
	// advertised prefix set is identical. A changes its own A→B outgoing
	// direction, so its distance to B and every route through it move.
	beforeEdge := a.Status().Scheduler
	if _, err := a.Change(ctx, LocalChange{Action: "cost", Peer: "B", Cost: 11}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		state := a.Status()
		return state.Settled && state.Scheduler.Runs > beforeEdge.Runs
	})
	afterEdge := a.Status().Scheduler
	if afterEdge.Runs <= beforeEdge.Runs {
		t.Fatalf("edge change did not trigger SPF: %+v", afterEdge)
	}
	decision, err = a.Lookup(flow)
	if err != nil || !decision.Found || decision.Metric != 11+20 {
		t.Fatalf("route after edge recalculation wrong: %+v %v", decision, err)
	}
}

func TestPrefixWithdrawThenReannounceStaysEqualToColdResult(t *testing.T) {
	dir := shortDirectory(t)
	shared := netip.MustParsePrefix("198.51.100.0/24")
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"},
			{ID: "B", Prefixes: []neighbor.Prefix{{Network: shared, Cost: 2}}},
			{ID: "C", Prefixes: []neighbor.Prefix{{Network: shared, Cost: 8}}},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 4, BToA: 4},
			{A: "A", B: "C", AToB: 4, BToA: 4},
		},
	}
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	runNode(t, cfg, "C", dir, Hooks{})
	waitSettled(t, a)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	flow := fib.Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: shared.Addr().Next(), Protocol: 17}
	eventually(t, func() bool {
		decision, _ := a.Lookup(flow)
		return decision.Found && decision.NextHop == "B"
	})
	first, err := a.Lookup(flow)
	if err != nil || !first.Found || first.NextHop != "B" {
		t.Fatalf("initial route wrong: %+v %v", first, err)
	}
	// Withdraw B's contribution and re-announce it at a cost that ties with C:
	// the re-added network must be fully reselected, not left without a winner.
	if _, err := b.Change(ctx, LocalChange{Action: "withdraw", Network: shared}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		decision, _ := a.Lookup(flow)
		return decision.Found && decision.NextHop == "C"
	})
	if _, err := b.Change(ctx, LocalChange{Action: "announce", Network: shared, Cost: 8}); err != nil {
		t.Fatal(err)
	}
	// Wait for the re-announced tie to converge: both origins at total 12,
	// giving two equal-cost first hops again.
	eventually(t, func() bool {
		calc := a.calculation.Load()
		if calc == nil {
			return false
		}
		choice, ok := calc.Desired.ExplainPrefix(shared)
		return ok && choice.Valid && len(choice.Winner.NextHops) == 2
	})
	calc := a.calculation.Load()
	choice, ok := calc.Desired.ExplainPrefix(shared)
	if !ok || !choice.Valid || len(choice.Winner.NextHops) != 2 {
		t.Fatalf("re-announced tie did not restore both equal-cost first hops: %+v", choice)
	}
	got, err := a.Lookup(flow)
	if err != nil {
		t.Fatal(err)
	}
	if got.Metric != 12 || got.NextHop == "" {
		t.Fatalf("installed lookup inconsistent with reselected choice: %+v", got)
	}
}
