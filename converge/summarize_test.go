package converge

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"routequill/fib"
	"routequill/neighbor"
	"routequill/probe"
)

func TestSummarizedInstallExplainsAndWithdraws(t *testing.T) {
	less := netip.MustParsePrefix("198.51.0.0/16")
	low := netip.MustParsePrefix("198.51.100.0/25")
	high := netip.MustParsePrefix("198.51.100.128/25")
	whole := netip.MustParsePrefix("198.51.100.0/24")
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A", Summarize: true},
			{ID: "B", Prefixes: []neighbor.Prefix{{Network: less}}},
			{ID: "D", Prefixes: []neighbor.Prefix{{Network: low}, {Network: high}}},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 5, BToA: 5},
			{A: "B", B: "D", AToB: 5, BToA: 5},
		}}
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	d := runNode(t, cfg, "D", dir, Hooks{})
	flow := fib.Flow{Source: netip.MustParseAddr("192.0.2.7"), Destination: netip.MustParseAddr("198.51.100.200"), Protocol: 17}
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.Prefix == whole && got.NextHop == "B" &&
			a.Status().InstalledRoutes == 2 && d.Status().InstalledRoutes == 3
	})
	image := a.Installed()
	if len(image.Groups) != 1 || image.Groups[0].Summary != whole ||
		len(image.Groups[0].Covered) != 2 || image.Groups[0].Covered[0] != low || image.Groups[0].Covered[1] != high {
		t.Fatalf("installed image does not record the summary group: %+v", image.Groups)
	}
	if len(image.Routes) != 2 || image.Routes[1].Prefix != whole {
		t.Fatalf("summarizing router installed %d routes", len(image.Routes))
	}
	if got := b.Installed(); len(got.Groups) != 0 || len(got.Routes) != 3 {
		t.Fatalf("router without summarize changed its table: %d routes %+v", len(got.Routes), got.Groups)
	}
	// Every original prefix stays individually explainable; the summary
	// itself was never advertised and has no explanation.
	for _, p := range []netip.Prefix{low, high} {
		choice, _, err := a.ExplainPrefix(p)
		if err != nil || !choice.Valid || choice.Winner.Prefix != p {
			t.Fatalf("original prefix %s lost its explanation: %+v %v", p, choice, err)
		}
	}
	if _, _, err := a.ExplainPrefix(whole); err == nil {
		t.Fatal("summary prefix has an explanation of its own")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	delivered, err := a.Probe(ctx, flow, 6, []byte("summarized"))
	if err != nil || delivered.Result != probe.Delivered || delivered.At != "D" {
		t.Fatalf("probe over summary: %+v %v", delivered, err)
	}
	if _, err := d.Change(ctx, LocalChange{Action: "withdraw", Network: high}); err != nil {
		t.Fatal(err)
	}
	// The withdrawn half must never match the stale summary; it falls
	// through to the less specific original route. Wait for every hop
	// to settle on the fall-through before probing.
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		via, _ := b.Lookup(flow)
		end, _ := d.Lookup(flow)
		return got.Found && got.Prefix == less && got.NextHop == "B" &&
			via.Found && via.Local && end.Found && end.Prefix == less
	})
	if got := a.Installed(); len(got.Groups) != 0 {
		t.Fatalf("summary survived the withdrawal: %+v", got.Groups)
	}
	fallback, err := a.Probe(ctx, flow, 6, nil)
	if err != nil || fallback.Result != probe.Delivered || fallback.At != "B" {
		t.Fatalf("withdrawn space did not fall through: %+v %v", fallback, err)
	}
	kept, err := a.Lookup(fib.Flow{Source: netip.MustParseAddr("192.0.2.7"),
		Destination: netip.MustParseAddr("198.51.100.7"), Protocol: 17})
	if err != nil || !kept.Found || kept.Prefix != low || kept.NextHop != "B" {
		t.Fatalf("remaining half: %+v %v", kept, err)
	}
}
