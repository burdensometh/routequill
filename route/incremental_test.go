package route

import (
	"math/rand"
	"net/netip"
	"reflect"
	"testing"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/spf"
)

func networkAt(i int) netip.Prefix {
	return netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
}

func fullSelect(t *testing.T, d *lsdb.Database, root neighbor.RouterID) (*spf.Paths, *Desired) {
	t.Helper()
	g := d.Snapshot()
	p, err := spf.Calculate(g, root)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := Select(g, p)
	if err != nil {
		t.Fatal(err)
	}
	return p, desired
}

func assertSameDesired(t *testing.T, got, want *Desired) {
	t.Helper()
	if got.Router != want.Router || got.Revision != want.Revision {
		t.Fatalf("revision mismatch: got %+v want %+v", got.Revision, want.Revision)
	}
	if len(got.rows) != len(want.rows) {
		t.Fatalf("choice count = %d, want %d", len(got.rows), len(want.rows))
	}
	for i, wantChoice := range want.rows {
		gotChoice := got.rows[i]
		if gotChoice.Prefix != wantChoice.Prefix || !reflect.DeepEqual(gotChoice, wantChoice) {
			t.Fatalf("choice at %d diverged:\n got %+v\nwant %+v", i, gotChoice, wantChoice)
		}
	}
}

func TestIncrementalMatchesColdSelectAcrossPrefixChanges(t *testing.T) {
	d := lsdb.New()
	const prefixCount = 400
	var routes []neighbor.Prefix
	for i := range prefixCount {
		routes = append(routes, neighbor.Prefix{Network: networkAt(i), Cost: uint32(1 + i%5)})
	}
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "D", Cost: 10}, {Peer: "E", Cost: 7}}, nil)
	apply(t, d, "D", 1, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes[:prefixCount/2])
	apply(t, d, "E", 1, []lsdb.Adjacency{{Peer: "A", Cost: 7}}, routes[prefixCount/2:])
	paths, previous := fullSelect(t, d, "A")
	previousView := d.Snapshot()
	rng := rand.New(rand.NewSource(42))
	seq := uint64(2)
	nextFresh := prefixCount
	for round := 0; round < 40; round++ {
		origin := neighbor.RouterID("D")
		var advertised []neighbor.Prefix
		for _, item := range d.Snapshot().Prefixes() {
			if item.Origin == origin {
				advertised = append(advertised, item.Prefix)
			}
		}
		for range 8 {
			idx := rng.Intn(len(advertised))
			switch rng.Intn(3) {
			case 0:
				advertised[idx].Cost = uint32(1 + rng.Intn(20))
			case 1:
				advertised = append(advertised[:idx], advertised[idx+1:]...)
			default:
				candidate := neighbor.Prefix{Network: networkAt(nextFresh), Cost: uint32(1 + rng.Intn(20))}
				nextFresh++
				advertised = append(advertised, candidate)
			}
			if len(advertised) == 0 {
				candidate := neighbor.Prefix{Network: networkAt(nextFresh), Cost: 1}
				nextFresh++
				advertised = append(advertised, candidate)
			}
		}
		apply(t, d, origin, seq, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, advertised)
		seq++
		g := d.Snapshot()
		if g.Revision().GraphHash != previousView.Revision().GraphHash {
			t.Fatalf("round %d: topology changed during a prefix-only test", round)
		}
		reusedPaths, ok := spf.Reuse(paths, g)
		if !ok {
			t.Fatalf("round %d: reuse refused despite unchanged graph hash", round)
		}
		diff := lsdb.DiffPrefixes(previousView, g)
		got, err := SelectIncremental(g, reusedPaths, previous, diff)
		if err != nil {
			t.Fatalf("round %d incremental: %v", round, err)
		}
		_, cold := fullSelect(t, d, "A")
		assertSameDesired(t, got, cold)
		previous = got
		paths = reusedPaths
		previousView = g
	}
}

func TestIncrementalHandlesOriginSourceAndCostSwings(t *testing.T) {
	d := lsdb.New()
	net := netip.MustParsePrefix("198.51.100.0/24")
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "B", Cost: 4}, {Peer: "C", Cost: 4}}, nil)
	apply(t, d, "B", 1, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{{Network: net, Cost: 2}})
	apply(t, d, "C", 1, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{{Network: net, Cost: 5}})
	paths, previous := fullSelect(t, d, "A")
	oldView := d.Snapshot()
	if choice, _ := previous.ExplainPrefix(net); !choice.Valid ||
		!reflect.DeepEqual(choice.Winner.Origins, []neighbor.RouterID{"B"}) {
		t.Fatalf("initial winner wrong: %+v", choice)
	}
	// C becomes equal-cost: the same-cost first-hop set must match a cold run.
	apply(t, d, "C", 2, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{{Network: net, Cost: 2}})
	g := d.Snapshot()
	reused, ok := spf.Reuse(paths, g)
	if !ok {
		t.Fatal("reuse refused despite unchanged graph")
	}
	got, err := SelectIncremental(g, reused, previous, lsdb.DiffPrefixes(oldView, g))
	if err != nil {
		t.Fatal(err)
	}
	_, cold := fullSelect(t, d, "A")
	assertSameDesired(t, got, cold)
	choice, _ := got.ExplainPrefix(net)
	if len(choice.Winner.NextHops) != 2 {
		t.Fatalf("equal-cost first hops not retained: %+v", choice.Winner)
	}
	// B withdraws: only C remains, and reselection must drop B everywhere.
	previous, oldView, paths = got, g, reused
	apply(t, d, "B", 2, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, nil)
	g = d.Snapshot()
	reused, ok = spf.Reuse(paths, g)
	if !ok {
		t.Fatal("reuse refused despite unchanged graph")
	}
	got, err = SelectIncremental(g, reused, previous, lsdb.DiffPrefixes(oldView, g))
	if err != nil {
		t.Fatal(err)
	}
	_, cold = fullSelect(t, d, "A")
	assertSameDesired(t, got, cold)
	choice, _ = got.ExplainPrefix(net)
	if !reflect.DeepEqual(choice.Winner.Origins, []neighbor.RouterID{"C"}) ||
		len(choice.Considered) != 1 || len(choice.Unreachable) != 0 {
		t.Fatalf("withdrawn origin lingered: %+v", choice)
	}
	// A local origin always wins, even with a worse remote total cost.
	previous, oldView, paths = got, g, reused
	apply(t, d, "A", 2, []lsdb.Adjacency{{Peer: "B", Cost: 4}, {Peer: "C", Cost: 4}},
		[]neighbor.Prefix{{Network: net, Cost: 50}})
	g = d.Snapshot()
	reused, ok = spf.Reuse(paths, g)
	if !ok {
		t.Fatal("reuse refused despite unchanged graph")
	}
	got, err = SelectIncremental(g, reused, previous, lsdb.DiffPrefixes(oldView, g))
	if err != nil {
		t.Fatal(err)
	}
	_, cold = fullSelect(t, d, "A")
	assertSameDesired(t, got, cold)
	if choice, _ = got.ExplainPrefix(net); !choice.Winner.Local {
		t.Fatalf("local origin did not win: %+v", choice.Winner)
	}
}

func TestIncrementalOnlyTouchesAffectedPrefixes(t *testing.T) {
	d := lsdb.New()
	const total = 5000
	var routes []neighbor.Prefix
	for i := range total {
		routes = append(routes, neighbor.Prefix{Network: networkAt(i), Cost: uint32(1 + i%3)})
	}
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "D", Cost: 10}}, nil)
	apply(t, d, "D", 1, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
	paths, previous := fullSelect(t, d, "A")
	oldView := d.Snapshot()
	routes[7].Cost = 99
	apply(t, d, "D", 2, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
	g := d.Snapshot()
	reused, ok := spf.Reuse(paths, g)
	if !ok {
		t.Fatal("reuse refused on unchanged graph")
	}
	diff := lsdb.DiffPrefixes(oldView, g)
	if len(diff.Changed) != 1 || len(diff.Added) != 0 || len(diff.Removed) != 0 {
		t.Fatalf("expected exactly one changed contribution, got %+v", diff)
	}
	got, err := SelectIncremental(g, reused, previous, diff)
	if err != nil {
		t.Fatal(err)
	}
	_, cold := fullSelect(t, d, "A")
	assertSameDesired(t, got, cold)
	// Untouched choices must be the exact retained values.
	for i := range total {
		if i == 7 {
			continue
		}
		network := networkAt(i)
		gotIdx, gotOK := got.indexOf(network)
		prevIdx, prevOK := previous.indexOf(network)
		if !gotOK || !prevOK || !reflect.DeepEqual(got.rows[gotIdx], previous.rows[prevIdx]) {
			t.Fatalf("untouched prefix %s was rebuilt", network)
		}
	}
	changedIdx, ok := got.indexOf(networkAt(7))
	if !ok || got.rows[changedIdx].Winner.Metric != 10+99 {
		t.Fatalf("changed prefix metric wrong: %+v", got.rows)
	}
}
