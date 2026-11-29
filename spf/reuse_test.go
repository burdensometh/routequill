package spf

import (
	"net/netip"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

func ad(id neighbor.RouterID, seq uint64, links []lsdb.Adjacency, prefixes []neighbor.Prefix) lsdb.Envelope {
	return lsdb.Envelope{Advertisement: lsdb.Advertisement{Origin: id,
		Version: lsdb.Version{Incarnation: 1, Sequence: seq}, ValidForMS: 30000, Links: links, Prefixes: prefixes}}
}

func TestReuseKeepsPathsForPrefixOnlyRevision(t *testing.T) {
	d := lsdb.New()
	net := netip.MustParsePrefix("198.51.100.0/24")
	ingest(t, d, "A", 1, lsdb.Adjacency{Peer: "B", Cost: 1}, lsdb.Adjacency{Peer: "C", Cost: 2})
	ingest(t, d, "B", 1, lsdb.Adjacency{Peer: "A", Cost: 7}, lsdb.Adjacency{Peer: "D", Cost: 5})
	ingest(t, d, "C", 1, lsdb.Adjacency{Peer: "A", Cost: 1}, lsdb.Adjacency{Peer: "D", Cost: 4})
	ingest(t, d, "D", 1, lsdb.Adjacency{Peer: "B", Cost: 1}, lsdb.Adjacency{Peer: "C", Cost: 8})
	if _, err := d.ApplyOrigin(ad("D", 2, []lsdb.Adjacency{{Peer: "B", Cost: 1}, {Peer: "C", Cost: 8}},
		[]neighbor.Prefix{{Network: net, Cost: 3}}), time.Unix(20, 0)); err != nil {
		t.Fatal(err)
	}
	before := d.Snapshot()
	paths, err := Calculate(before, "A")
	if err != nil {
		t.Fatal(err)
	}
	// Prefix-only revision: same topology, a second announcement for the network.
	if _, err := d.ApplyOrigin(ad("D", 3, []lsdb.Adjacency{{Peer: "B", Cost: 1}, {Peer: "C", Cost: 8}},
		[]neighbor.Prefix{{Network: net, Cost: 9}}), time.Unix(21, 0)); err != nil {
		t.Fatal(err)
	}
	after := d.Snapshot()
	if after.Revision().GraphHash != before.Revision().GraphHash {
		t.Fatal("prefix revision changed the graph fingerprint")
	}
	reused, ok := Reuse(paths, after)
	if !ok {
		t.Fatal("prefix-only revision refused SPF reuse")
	}
	if reused.Revision() != after.Revision() || reused.Stats().Reused != 1 {
		t.Fatalf("reused paths not pinned to the new view: %+v", reused.Stats())
	}
	if reused.Stats().Expanded != paths.Stats().Expanded || reused.Stats().Scanned != paths.Stats().Scanned {
		t.Fatal("reuse altered the underlying SPF statistics")
	}
	cold, err := Calculate(after, "A")
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range after.Nodes() {
		if got, want := reused.ExplainPath(node), cold.ExplainPath(node); !pathsEqual(got, want) {
			t.Fatalf("reused path for %s = %+v, cold result = %+v", node, got, want)
		}
	}
}

func TestReuseRejectedWhenDirectedEdgeChanges(t *testing.T) {
	d := lsdb.New()
	ingest(t, d, "A", 1, lsdb.Adjacency{Peer: "B", Cost: 4})
	ingest(t, d, "B", 1, lsdb.Adjacency{Peer: "A", Cost: 4})
	before := d.Snapshot()
	paths, err := Calculate(before, "A")
	if err != nil {
		t.Fatal(err)
	}
	// Same prefix content (none), but the directed edge cost changes.
	ingest(t, d, "B", 2, lsdb.Adjacency{Peer: "A", Cost: 9})
	after := d.Snapshot()
	if after.Revision().GraphHash == before.Revision().GraphHash {
		t.Fatal("edge cost change did not change the graph fingerprint")
	}
	if _, ok := Reuse(paths, after); ok {
		t.Fatal("SPF reuse was allowed after a directed edge cost change")
	}
	if _, ok := Reuse(nil, after); ok {
		t.Fatal("SPF reuse accepted a nil previous result")
	}
}

func TestReuseRejectedWhenEdgeAppearsWithIdenticalPrefixes(t *testing.T) {
	d := lsdb.New()
	net := netip.MustParsePrefix("198.51.100.0/24")
	ingest(t, d, "A", 1, lsdb.Adjacency{Peer: "B", Cost: 4})
	if _, err := d.ApplyOrigin(ad("B", 1, []lsdb.Adjacency{{Peer: "A", Cost: 4}},
		[]neighbor.Prefix{{Network: net}}), time.Unix(20, 0)); err != nil {
		t.Fatal(err)
	}
	before := d.Snapshot()
	paths, err := Calculate(before, "A")
	if err != nil {
		t.Fatal(err)
	}
	// A new adjacency comes up while the announced prefix set stays identical.
	ingest(t, d, "A", 2, lsdb.Adjacency{Peer: "B", Cost: 4}, lsdb.Adjacency{Peer: "C", Cost: 2})
	ingest(t, d, "C", 1, lsdb.Adjacency{Peer: "A", Cost: 2})
	if _, err := d.ApplyOrigin(ad("B", 2, []lsdb.Adjacency{{Peer: "A", Cost: 4}},
		[]neighbor.Prefix{{Network: net}}), time.Unix(21, 0)); err != nil {
		t.Fatal(err)
	}
	after := d.Snapshot()
	if after.Revision().PrefixHash != before.Revision().PrefixHash {
		t.Fatal("test setup changed the prefix set")
	}
	if _, ok := Reuse(paths, after); ok {
		t.Fatal("SPF reuse was allowed although the edge set changed")
	}
}

func pathsEqual(a, b Path) bool {
	return a.Node == b.Node && a.Reachable == b.Reachable && a.Distance == b.Distance &&
		slicesEqual(a.Predecessors, b.Predecessors) && slicesEqual(a.FirstHops, b.FirstHops)
}

func slicesEqual(a, b []neighbor.RouterID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
