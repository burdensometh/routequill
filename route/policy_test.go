package route

import (
	"net/netip"
	"reflect"
	"slices"
	"testing"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/spf"
)

func sortedHops(hops []neighbor.RouterID) []neighbor.RouterID {
	out := slices.Clone(hops)
	slices.Sort(out)
	return out
}

func TestSelectMarksLowMigrationPrefixesOnly(t *testing.T) {
	d := lsdb.New()
	enabled := netip.MustParsePrefix("198.51.100.0/24")
	plain := netip.MustParsePrefix("203.0.113.0/24")
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "B", Cost: 2}, {Peer: "C", Cost: 2}}, nil)
	apply(t, d, "B", 1, []lsdb.Adjacency{{Peer: "A", Cost: 2}},
		[]neighbor.Prefix{{Network: enabled, LowMigration: true}, {Network: plain}})
	apply(t, d, "C", 1, []lsdb.Adjacency{{Peer: "A", Cost: 2}},
		[]neighbor.Prefix{{Network: enabled, LowMigration: true}, {Network: plain}})
	g := d.Snapshot()
	p, err := spf.Calculate(g, "A")
	if err != nil {
		t.Fatal(err)
	}

	// Policy derived from the graph view like the production node does.
	var opted []netip.Prefix
	g.EachPrefix(func(item lsdb.AnnouncedPrefix) {
		if item.LowMigration {
			opted = append(opted, item.Network)
		}
	})
	desired, err := Select(g, p, SelectOptions{LowMigration: opted})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := desired.ExplainPrefix(enabled)
	if !ok || got.Winner.HashVersion != 2 ||
		!reflect.DeepEqual(sortedHops(got.Winner.NextHops), []neighbor.RouterID{"B", "C"}) {
		t.Fatalf("enabled prefix not marked v2: %+v", got)
	}
	other, ok := desired.ExplainPrefix(plain)
	if !ok || other.Winner.HashVersion != 0 {
		t.Fatalf("plain prefix must keep the v1 default: %+v", other)
	}

	// Without options every prefix stays on the v1 mapping.
	defaultDesired, err := Select(g, p)
	if err != nil {
		t.Fatal(err)
	}
	again, _ := defaultDesired.ExplainPrefix(enabled)
	if again.Winner.HashVersion != 0 {
		t.Fatalf("default selection must remain v1: %+v", again.Winner)
	}
}

func TestSelectRejectsMultipleOptions(t *testing.T) {
	d := lsdb.New()
	apply(t, d, "A", 1, nil, []neighbor.Prefix{{Network: netip.MustParsePrefix("192.0.2.0/24")}})
	g := d.Snapshot()
	p, err := spf.Calculate(g, "A")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Select(g, p, SelectOptions{}, SelectOptions{}); err == nil {
		t.Fatal("multiple SelectOptions values were accepted")
	}
}

func TestLocalPrefixNeverCarriesFlowHash(t *testing.T) {
	d := lsdb.New()
	local := netip.MustParsePrefix("192.0.2.0/24")
	// The origin marks the prefix, but on the origin itself it is a local
	// delivery route with no ECMP vector to hash over.
	apply(t, d, "A", 1, nil, []neighbor.Prefix{{Network: local, LowMigration: true}})
	g := d.Snapshot()
	p, err := spf.Calculate(g, "A")
	if err != nil {
		t.Fatal(err)
	}
	desired, err := Select(g, p, SelectOptions{LowMigration: []netip.Prefix{local}})
	if err != nil {
		t.Fatal(err)
	}
	choice, ok := desired.ExplainPrefix(local)
	if !ok || !choice.Winner.Local || choice.Winner.HashVersion != 0 || len(choice.Winner.NextHops) != 0 {
		t.Fatalf("local route must not carry a flow hash: %+v", choice.Winner)
	}
}
