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

func retentionConfig(retentionMS int) neighbor.Config {
	d := netip.MustParsePrefix("198.51.100.0/24")
	return neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 150, RetentionMS: retentionMS,
		RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("192.0.2.0/24")}}},
			{ID: "B"},
			{ID: "C"},
			{ID: "D", Prefixes: []neighbor.Prefix{{Network: d}}},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 10, BToA: 10},
			{A: "A", B: "C", AToB: 10, BToA: 10},
			{A: "B", B: "D", AToB: 10, BToA: 10},
			{A: "C", B: "D", AToB: 10, BToA: 10},
		}}
}

func startDiamond(t *testing.T, cfg neighbor.Config) map[neighbor.RouterID]*Node {
	t.Helper()
	dir := shortDirectory(t)
	nodes := make(map[neighbor.RouterID]*Node, len(cfg.Routers))
	for _, r := range cfg.Routers {
		nodes[r.ID] = runNode(t, cfg, r.ID, dir, Hooks{})
	}
	// Require every node to share a settled graph and prefix view, so the
	// initial forwarding table already carries all equal-cost first hops.
	eventually(t, func() bool {
		var graph, prefix string
		first := true
		for _, node := range nodes {
			state := node.Status()
			if !state.Settled || len(state.Watermarks) != len(cfg.Routers) {
				return false
			}
			for _, w := range state.Watermarks {
				if !w.Live {
					return false
				}
			}
			source := state.Source
			if first {
				graph, prefix, first = source.GraphHash, source.PrefixHash, false
			}
			if source.GraphHash != graph || source.PrefixHash != prefix {
				return false
			}
		}
		return true
	})
	return nodes
}

// flowVia finds a source port whose first hop from A to D is the wanted peer,
// using only the installed table.
func flowVia(t *testing.T, a *Node, first neighbor.RouterID) fib.Flow {
	t.Helper()
	dst := netip.MustParseAddr("198.51.100.7")
	for port := 12000; port < 12400; port++ {
		f := fib.Flow{Source: netip.MustParseAddr("192.0.2.10"), Destination: dst,
			SourcePort: uint16(port), DestPort: 33434, Protocol: 17}
		got, err := a.Lookup(f)
		if err == nil && got.Found && got.NextHop == first {
			return f
		}
	}
	t.Fatalf("no flow selects %s as first hop", first)
	return fib.Flow{}
}

func inRetention(n *Node, peer neighbor.RouterID) bool {
	for _, r := range n.Status().Retention.Active {
		if r == peer {
			return true
		}
	}
	return false
}

func TestRetainedPathDeliversThenFallsBack(t *testing.T) {
	cfg := retentionConfig(450)
	nodes := startDiamond(t, cfg)
	a, b, d := nodes["A"], nodes["B"], nodes["D"]
	flow := flowVia(t, a, "B")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if trace, err := a.Probe(ctx, flow, 8, []byte("pre-pause")); err != nil || trace.Result != probe.Delivered {
		t.Fatalf("baseline delivery: %+v %v", trace, err)
	}

	// Pause the greeting exchange on A's side of A–B. The adjacency ages into
	// retention while the installed path stays in service.
	if _, err := a.Change(ctx, LocalChange{Action: "pause", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inRetention(a, "B") })
	if got, _ := a.Lookup(flow); !got.Found || got.NextHop != "B" {
		t.Fatalf("retention dropped the installed path: %+v", got)
	}
	trace, err := a.Probe(ctx, flow, 8, []byte("in-retention"))
	if err != nil || trace.Result != probe.Delivered || trace.At != "D" ||
		len(trace.Hops) != 3 || trace.Hops[0].Decision.NextHop != "B" || !trace.Hops[0].Retained {
		t.Fatalf("retained path did not deliver with a retained marker: %+v %v", trace, err)
	}

	// Let the retention deadline pass without a reconnect: the edge is
	// withdrawn and the alternate path through C takes over.
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "C"
	})
	if inRetention(a, "B") {
		t.Fatal("retention remained active after its deadline")
	}
	trace, err = a.Probe(ctx, flow, 8, []byte("post-fallback"))
	if err != nil || trace.Result != probe.Delivered || trace.At != "D" ||
		len(trace.Hops) == 0 || trace.Hops[0].Decision.NextHop != "C" || trace.Hops[0].Retained {
		t.Fatalf("fallback path: %+v %v", trace, err)
	}
	if state := a.Status(); state.Retention.Entries == 0 || state.Retention.Expired == 0 {
		t.Fatalf("retention accounting missing: %+v", state.Retention)
	}
	_ = b
	_ = d
}

func TestTimelyReconnectClearsRetention(t *testing.T) {
	cfg := retentionConfig(2_000)
	nodes := startDiamond(t, cfg)
	a := nodes["A"]
	flow := flowVia(t, a, "B")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := a.Change(ctx, LocalChange{Action: "pause", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inRetention(a, "B") })
	before, _ := a.Change(ctx, LocalChange{Action: "resume", Peer: "B"})
	if before.Session == nil {
		t.Fatal("resume did not report the session")
	}
	eventually(t, func() bool { return !inRetention(a, "B") })
	eventually(t, func() bool {
		session, ok := a.links.Session("B")
		return ok && session.Up && !session.InRetention() && session.Paused == false
	})
	// The timely reconnect did not force a fresh adjacency session.
	after, ok := a.links.Session("B")
	if !ok || after.Generation != before.Session.Generation || !after.Up {
		t.Fatalf("timely reconnect changed the session: before=%+v after=%+v", before.Session, after)
	}
	trace, err := a.Probe(ctx, flow, 8, []byte("after-reconnect"))
	if err != nil || trace.Result != probe.Delivered || trace.At != "D" || len(trace.Hops) == 0 ||
		trace.Hops[0].Decision.NextHop != "B" || trace.Hops[0].Retained {
		t.Fatalf("reconnected path: %+v %v", trace, err)
	}
	if state := a.Status(); state.Retention.Renewed == 0 {
		t.Fatalf("timely reconnect was not counted as a renewal: %+v", state.Retention)
	}
}

func TestExplicitBreakEndsRetentionBeforeDeadline(t *testing.T) {
	cfg := retentionConfig(5_000)
	nodes := startDiamond(t, cfg)
	a, b := nodes["A"], nodes["B"]
	flow := flowVia(t, a, "B")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := a.Change(ctx, LocalChange{Action: "pause", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inRetention(a, "B") })
	// B explicitly withdraws A–B while A is retaining; that confirmed break
	// must end retention immediately rather than at the long deadline.
	if _, err := b.Change(ctx, LocalChange{Action: "down", Peer: "A"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return !inRetention(a, "B") })
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "C"
	})
	if state := a.Status(); state.Retention.Broken == 0 {
		t.Fatalf("explicit break was not recorded: %+v", state.Retention)
	}
	trace, err := a.Probe(ctx, flow, 8, []byte("after-break"))
	if err != nil || trace.Result != probe.Delivered || trace.At != "D" ||
		len(trace.Hops) == 0 || trace.Hops[0].Decision.NextHop != "C" {
		t.Fatalf("path after explicit break: %+v %v", trace, err)
	}
}

func TestResumeCannotOverrideExplicitDown(t *testing.T) {
	cfg := retentionConfig(5_000)
	nodes := startDiamond(t, cfg)
	a := nodes["A"]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := a.Change(ctx, LocalChange{Action: "down", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Change(ctx, LocalChange{Action: "pause", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Change(ctx, LocalChange{Action: "resume", Peer: "B"}); err != nil {
		t.Fatal(err)
	}
	// Give any stray greeting time to land; the explicit down must still hold.
	time.Sleep(200 * time.Millisecond)
	session, ok := a.links.Session("B")
	if !ok || session.Up || session.Enabled || session.InRetention() {
		t.Fatalf("resume bypassed an active explicit down: %+v", session)
	}
	got, _ := a.Lookup(flowVia(t, a, "C"))
	if !got.Found || got.NextHop != "C" {
		t.Fatalf("downed link still carried traffic: %+v", got)
	}
}
