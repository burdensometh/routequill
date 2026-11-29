package lsdb

import (
	"net/netip"
	"reflect"
	"testing"
	"time"

	"routequill/neighbor"
)

func prefix(network string, cost uint32) neighbor.Prefix {
	return neighbor.Prefix{Network: netip.MustParsePrefix(network), Cost: cost}
}

func applyAd(t testing.TB, d *Database, id neighbor.RouterID, seq uint64, links []Adjacency, prefixes []neighbor.Prefix) {
	t.Helper()
	env := Envelope{Advertisement: Advertisement{Origin: id, Version: Version{Incarnation: 1, Sequence: seq},
		ValidForMS: 30000, Links: links, Prefixes: prefixes}}
	rec, err := d.ApplyOrigin(env, time.Unix(20, 0))
	if err != nil || rec.Disposition != Accepted {
		t.Fatalf("apply %s: %+v %v", id, rec, err)
	}
}

func TestPrefixDiffClassifiesAddRemoveAndCostChange(t *testing.T) {
	d := New()
	n1, n2, n3 := netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("192.0.2.0/25")
	applyAd(t, d, "B", 1, []Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{
		prefix(n1.String(), 2), prefix(n2.String(), 7),
	})
	before := d.Snapshot()
	// n1 cost changes, n2 is withdrawn by B, n3 is newly announced.
	applyAd(t, d, "B", 2, []Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{
		prefix(n1.String(), 5), prefix(n3.String(), 1),
	})
	after := d.Snapshot()
	diff := DiffPrefixes(before, after)
	if want := []PrefixEntry{{Origin: "B", Network: n3, Cost: 1}}; !reflect.DeepEqual(diff.Added, want) {
		t.Fatalf("added = %+v, want %+v", diff.Added, want)
	}
	if want := []PrefixEntry{{Origin: "B", Network: n2, Cost: 7}}; !reflect.DeepEqual(diff.Removed, want) {
		t.Fatalf("removed = %+v, want %+v", diff.Removed, want)
	}
	if want := []PrefixEntry{{Origin: "B", Network: n1, Cost: 5}}; !reflect.DeepEqual(diff.Changed, want) {
		t.Fatalf("changed = %+v, want %+v", diff.Changed, want)
	}
	got := diff.AffectedNetworks()
	want := []netip.Prefix{n3, n1, n2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("affected = %+v, want %+v", got, want)
	}
}

func TestPrefixDiffIsEmptyForGraphOnlyRevision(t *testing.T) {
	d := New()
	net := netip.MustParsePrefix("198.51.100.0/24")
	applyAd(t, d, "A", 1, []Adjacency{{Peer: "B", Cost: 4}}, nil)
	applyAd(t, d, "B", 1, []Adjacency{{Peer: "A", Cost: 9}}, []neighbor.Prefix{prefix(net.String(), 1)})
	before := d.Snapshot()
	// Only the directed edge cost moves; the prefix set is untouched.
	applyAd(t, d, "B", 2, []Adjacency{{Peer: "A", Cost: 12}}, []neighbor.Prefix{prefix(net.String(), 1)})
	after := d.Snapshot()
	if after.Revision().Graph == before.Revision().Graph {
		t.Fatal("edge cost change did not advance the graph revision")
	}
	if diff := DiffPrefixes(before, after); len(diff.Added)+len(diff.Removed)+len(diff.Changed) != 0 {
		t.Fatalf("graph-only revision produced prefix changes: %+v", diff)
	}
}

func TestPrefixDiffTracksOriginAddAndRemovalForSameNetwork(t *testing.T) {
	d := New()
	net := netip.MustParsePrefix("198.51.100.0/24")
	applyAd(t, d, "B", 1, []Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{prefix(net.String(), 2)})
	before := d.Snapshot()
	applyAd(t, d, "C", 1, []Adjacency{{Peer: "A", Cost: 5}}, []neighbor.Prefix{prefix(net.String(), 2)})
	after := d.Snapshot()
	diff := DiffPrefixes(before, after)
	if want := []PrefixEntry{{Origin: "C", Network: net, Cost: 2}}; !reflect.DeepEqual(diff.Added, want) {
		t.Fatalf("added origin = %+v, want %+v", diff.Added, want)
	}
	if len(diff.Removed) != 0 || len(diff.Changed) != 0 {
		t.Fatalf("unexpected changes: %+v", diff)
	}
}
