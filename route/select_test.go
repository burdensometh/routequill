package route

import (
	"net/netip"
	"reflect"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/spf"
)

func apply(t testing.TB, d *lsdb.Database, id neighbor.RouterID, seq uint64, links []lsdb.Adjacency, prefixes []neighbor.Prefix) {
	t.Helper()
	a := lsdb.Advertisement{Origin: id, Version: lsdb.Version{Incarnation: 1, Sequence: seq},
		ValidForMS: 30000, Links: links, Prefixes: prefixes}
	if r, err := d.ApplyOrigin(lsdb.Envelope{Advertisement: a}, time.Unix(20, 0)); err != nil || r.Disposition != lsdb.Accepted {
		t.Fatalf("apply: %+v %v", r, err)
	}
}

func TestOriginCostAndEqualSourceUnion(t *testing.T) {
	d := lsdb.New()
	dst := netip.MustParsePrefix("198.51.100.0/24")
	ad := []neighbor.Prefix{{Network: dst}}
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "B", Cost: 4}, {Peer: "C", Cost: 3}}, nil)
	apply(t, d, "B", 1, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, ad)
	apply(t, d, "C", 1, []lsdb.Adjacency{{Peer: "A", Cost: 7}}, []neighbor.Prefix{{Network: dst, Cost: 1}})
	g := d.Snapshot()
	p, err := spf.Calculate(g, "A")
	if err != nil {
		t.Fatal(err)
	}
	s, err := Select(g, p)
	if err != nil {
		t.Fatal(err)
	}
	choice, ok := s.ExplainPrefix(dst)
	if !ok || !choice.Valid || choice.Winner.Metric != 4 ||
		!reflect.DeepEqual(choice.Winner.Origins, []neighbor.RouterID{"B", "C"}) || len(choice.Winner.NextHops) != 2 {
		t.Fatalf("bad tie: %+v", choice)
	}
	apply(t, d, "A", 2, []lsdb.Adjacency{{Peer: "B", Cost: 4}, {Peer: "C", Cost: 3}}, []neighbor.Prefix{{Network: dst, Cost: 30}})
	if _, err := Select(d.Snapshot(), p); err == nil {
		t.Fatal("mixed graph versions passed")
	}
	g = d.Snapshot()
	p, _ = spf.Calculate(g, "A")
	s, err = Select(g, p)
	if err != nil {
		t.Fatal(err)
	}
	choice, _ = s.ExplainPrefix(dst)
	if !choice.Winner.Local || len(choice.Winner.NextHops) != 0 {
		t.Fatalf("local route didn't take precedence")
	}
}

func TestExplicitTerminationWinsSamePrefix(t *testing.T) {
	d := lsdb.New()
	dst := netip.MustParsePrefix("198.51.100.0/24")
	apply(t, d, "A", 1, []lsdb.Adjacency{{Peer: "B", Cost: 4}}, nil)
	apply(t, d, "B", 1, []lsdb.Adjacency{{Peer: "A", Cost: 4}}, []neighbor.Prefix{{Network: dst}})
	g := d.Snapshot()
	p, err := spf.Calculate(g, "A")
	if err != nil {
		t.Fatal(err)
	}
	s, err := SelectWithPolicy(g, p, []netip.Prefix{dst})
	if err != nil {
		t.Fatal(err)
	}
	choice, ok := s.ExplainPrefix(dst)
	if !ok || !choice.Valid || !choice.Winner.Terminate || choice.Winner.Local || len(choice.Winner.NextHops) != 0 {
		t.Fatalf("termination did not win: %+v", choice)
	}
	if len(choice.Considered) != 1 || choice.Considered[0].Origin != "B" {
		t.Fatalf("remote candidate no longer explained: %+v", choice)
	}
	found := false
	for _, c := range s.Candidates() {
		if c.Prefix == dst {
			found = c.Terminate
		}
	}
	if !found {
		t.Fatal("terminate candidate missing from installed set")
	}
	quiet := netip.MustParsePrefix("203.0.113.0/24")
	s, err = SelectWithPolicy(g, p, []netip.Prefix{quiet})
	if err != nil {
		t.Fatal(err)
	}
	choice, ok = s.ExplainPrefix(quiet)
	if !ok || !choice.Valid || !choice.Winner.Terminate || len(choice.Considered) != 0 {
		t.Fatalf("termination without any announced candidate: %+v", choice)
	}
	unmasked := netip.MustParsePrefix("203.0.113.7/24")
	if _, err := SelectWithPolicy(g, p, []netip.Prefix{unmasked}); err == nil {
		t.Fatal("noncanonical termination accepted")
	}
}

func BenchmarkPrefixBurst(b *testing.B) {
	d := lsdb.New()
	var routes []neighbor.Prefix
	for i := range 100000 {
		p := netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
		routes = append(routes, neighbor.Prefix{Network: p})
	}
	apply(b, d, "A", 1, []lsdb.Adjacency{{Peer: "D", Cost: 10}}, nil)
	apply(b, d, "D", 1, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range 64 {
			routes[j].Cost = uint32(i%9 + 1)
		}
		apply(b, d, "D", uint64(i)+2, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
		g := d.Snapshot()
		p, err := spf.Calculate(g, "A")
		if err != nil {
			b.Fatal(err)
		}
		r, err := Select(g, p)
		if err != nil {
			b.Fatal(err)
		}
		c, _ := r.ExplainPrefix(routes[0].Network)
		if len(r.ordered) != 100000 || c.Winner.Metric != uint64(11+i%9) {
			b.Fatal("incorrect prefix calculation")
		}
	}
}
