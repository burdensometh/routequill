package converge

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/probe"
)

// parallelConfig builds A—B over two independent links plus a single B—D link.
// The two A–B links have distinct directed costs so an ECMP vector over B is
// exposed even before any traffic is generated.
func parallelConfig() neighbor.Config {
	return neighbor.Config{
		Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"},
			{ID: "B", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}}},
			{ID: "D"},
		},
		Links: []neighbor.Link{
			{A: "A", B: "B", ID: "l1", AToB: 5, BToA: 5},
			{A: "A", B: "B", ID: "l2", AToB: 5, BToA: 5},
			{A: "B", B: "D", AToB: 7, BToA: 7},
		},
	}
}

func flowFor(dst string, sport uint16) fib.Flow {
	return fib.Flow{Source: netip.MustParseAddr("192.0.2.10"),
		Destination: netip.MustParseAddr(dst), SourcePort: sport, DestPort: 33434, Protocol: 17}
}

// TestParallelLinksAreDistinctAdjacencies proves both links appear as separate
// directed edges and yield two independently selected first hops.
func TestParallelLinksAreDistinctAdjacencies(t *testing.T) {
	cfg := parallelConfig()
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	runNode(t, cfg, "B", dir, Hooks{})
	runNode(t, cfg, "D", dir, Hooks{})

	eventually(t, func() bool {
		got, _ := a.Lookup(flowFor("198.51.100.7", 12000))
		return got.Found && got.NextHop == "B" && a.Status().Installed.Generation > 0
	})

	edges := a.Graph().Edges()
	var links []neighbor.LinkID
	for _, e := range edges {
		if e.From == "A" && e.To == "B" {
			links = append(links, e.Link)
		}
	}
	if len(links) != 2 {
		t.Fatalf("expected two A→B edges, got %+v", links)
	}
	if links[0] == links[1] {
		t.Fatalf("parallel edges share identity %q", links[0])
	}

	choice, _, err := a.ExplainPrefix(netip.MustParsePrefix("198.51.100.0/24"))
	if err != nil || !choice.Valid {
		t.Fatalf("prefix choice %+v %v", choice, err)
	}
	if len(choice.Winner.NextHops) != 2 || len(choice.Winner.NextLinks) != 2 {
		t.Fatalf("expected ECMP over two links, got %+v", choice.Winner)
	}
	if choice.Winner.NextLinks[0] == choice.Winner.NextLinks[1] {
		t.Fatalf("ECMP repeated a single link identity: %+v", choice.Winner)
	}
}

// TestClosingPreferredLinkUsesParallel proves that closing the link a flow
// currently prefers reroutes that flow over the surviving parallel link while
// preserving sessions unrelated to the closed adjacency.
func TestClosingPreferredLinkUsesParallel(t *testing.T) {
	cfg := parallelConfig()
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	runNode(t, cfg, "D", dir, Hooks{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	flow := flowFor("198.51.100.7", 12000)
	var before fib.Decision
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		before = got
		// Both A and B must have installed a generation before the probe can
		// be delivered end to end.
		return got.Found && got.NextHop == "B" && got.NextLink != "" &&
			b.Status().InstalledRoutes == 1 && b.Status().Settled
	})
	first := before.NextLink

	// Identify the surviving link so we can assert the probe moves onto it.
	surviving := neighbor.LinkID("l1")
	if first == "l1" {
		surviving = "l2"
	}

	trace, err := a.Probe(ctx, flow, 8, []byte("parallel"))
	if err != nil || trace.Result != probe.Delivered || trace.Hops[0].Decision.NextLink != first {
		t.Fatalf("pre-close probe %+v %v", trace, err)
	}

	rec, err := a.Change(ctx, LocalChange{Action: "down", Peer: "B", Link: first})
	if err != nil || !rec.Changed {
		t.Fatalf("close link %q: %+v %v", first, rec, err)
	}

	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "B" && got.NextLink == surviving
	})

	// The peer session for the surviving link must still be live.
	if s, ok := a.links.Link("B", surviving); !ok || !s.Up || !s.Enabled {
		t.Fatalf("surviving link session was disturbed: %+v", s)
	}
	if s, ok := a.links.Link("B", first); !ok || s.Up || s.Enabled {
		t.Fatalf("closed link session is still live: %+v", s)
	}
	// Closing one local adjacency must not tear down the peer's unaffected
	// sessions; it only stops A claiming that link, so the edge leaves both
	// graphs while B's own session table keeps the pair reachable.
	if s, ok := b.links.Link("A", surviving); !ok || !s.Up {
		t.Fatalf("B lost the surviving parallel session: %+v", s)
	}
	eventually(t, func() bool {
		for _, e := range b.Graph().Edges() {
			if e.From == "B" && e.To == "A" && e.Link == first {
				return false
			}
		}
		return true
	})

	rerouted, err := a.Probe(ctx, flow, 8, []byte("parallel"))
	if err != nil || rerouted.Result != probe.Delivered || rerouted.At != "B" {
		t.Fatalf("post-close probe %+v %v", rerouted, err)
	}
	if rerouted.Hops[0].Decision.NextLink != surviving {
		t.Fatalf("probe used %q instead of surviving link %q", rerouted.Hops[0].Decision.NextLink, surviving)
	}
}

// TestDelayedLinkAdvertisementCannotResurrectClosedLink proves that a legal
// but delayed advertisement for the closed link cannot select it again: the
// local end no longer claims the link, and stale versions are fenced.
func TestDelayedLinkAdvertisementCannotResurrectClosedLink(t *testing.T) {
	cfg := parallelConfig()
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	runNode(t, cfg, "B", dir, Hooks{})
	runNode(t, cfg, "D", dir, Hooks{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	eventually(t, func() bool {
		_, ok := a.links.Link("B", "l1")
		return ok && a.Status().Installed.Generation > 0
	})
	if _, err := a.Change(ctx, LocalChange{Action: "down", Peer: "B", Link: "l1"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		for _, e := range a.Graph().Edges() {
			if e.From == "A" && e.To == "B" && e.Link == "l1" {
				return false
			}
		}
		return true
	})

	// The supply of B's current watermark lets us craft both a fresh and a
	// delayed advertisement that still claims the closed link.
	mark, ok := a.db.Watermark("B")
	if !ok {
		t.Fatal("no B watermark")
	}
	fresh := lsdb.Envelope{Advertisement: lsdb.Advertisement{
		Origin: "B", Version: lsdb.Version{Incarnation: mark.Version.Incarnation, Sequence: mark.Version.Sequence + 1},
		ValidForMS: int64(cfg.LifetimeMS),
		Links:      []lsdb.Adjacency{{Peer: "A", Link: "l1", Cost: 5}, {Peer: "A", Link: "l2", Cost: 5}},
		Prefixes:   []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}},
	}}
	rec, err := a.db.ApplyOrigin(fresh, a.clock.Now())
	if err != nil || rec.Disposition != lsdb.Accepted {
		t.Fatalf("fresh advertisement with closed link: %+v %v", rec, err)
	}
	// Even a fresh advertisement that still claims l1 cannot create the edge,
	// because A no longer claims that link itself.
	eventually(t, func() bool {
		for _, e := range a.Graph().Edges() {
			if e.From == "A" && e.To == "B" && e.Link == "l1" {
				return false
			}
		}
		return true
	})

	// A delayed advertisement at an older legal version is fenced as stale and
	// must not disturb the winning route.
	delayed := fresh
	delayed.Advertisement.Version.Sequence = mark.Version.Sequence
	rec, err = a.db.ApplyOrigin(delayed, a.clock.Now())
	if err != nil || rec.Disposition != lsdb.Stale {
		t.Fatalf("delayed advertisement: %+v %v", rec, err)
	}
	eventually(t, func() bool {
		got, _ := a.Lookup(flowFor("198.51.100.7", 12000))
		return got.Found && got.NextHop == "B"
	})
	got, err := a.Lookup(flowFor("198.51.100.7", 12000))
	if err != nil || got.NextLink == "l1" {
		t.Fatalf("closed link selected after delayed advertisement: %+v %v", got, err)
	}
	if s, _ := a.links.Link("B", "l1"); s.Up {
		t.Fatal("closed link session revived")
	}
}

// TestSingleLinkTopologyKeepsImplicitIdentity proves that a topology with one
// link per pair still installs a next-hop vector with no link identities, so
// existing images and flow assignments are unchanged.
func TestSingleLinkTopologyKeepsImplicitIdentity(t *testing.T) {
	p := netip.MustParsePrefix("198.51.100.0/24")
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B", Prefixes: []neighbor.Prefix{{Network: p}}}},
		Links:   []neighbor.Link{{A: "A", B: "B", AToB: 5, BToA: 20}}}
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	flow := flowFor("198.51.100.7", 12000)
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "B" && b.Status().InstalledRoutes == 1
	})
	got, err := a.Lookup(flow)
	if err != nil || got.NextLink != "" {
		t.Fatalf("single-link decision gained an identity: %+v %v", got, err)
	}
	row, ok := a.Installed().Routes[0].NextHops, true
	if !ok || len(row) != 1 || row[0] != "B" {
		t.Fatalf("next hops %+v", row)
	}
	if links := a.Installed().Routes[0].NextLinks; len(links) != 0 {
		t.Fatalf("single-link image emitted next links: %+v", links)
	}
	for _, e := range a.Graph().Edges() {
		if e.Link != "" {
			t.Fatalf("single-link graph edge has identity %q", e.Link)
		}
	}
}
