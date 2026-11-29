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
		if len(r.rows) != 100000 || c.Winner.Metric != uint64(11+i%9) {
			b.Fatal("incorrect prefix calculation")
		}
	}
}

// BenchmarkPrefixBurstIncremental exercises the stable-topology fast path: the
// graph hash is unchanged across the 64-prefix metric revision, so the SPF tree
// is reused and only the touched prefixes are reselected. It must land on the
// same winner and metric as BenchmarkPrefixBurst while re-evaluating far fewer
// than all 100,000 prefixes.
func BenchmarkPrefixBurstIncremental(b *testing.B) {
	d := lsdb.New()
	var routes []neighbor.Prefix
	for i := range 100000 {
		p := netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
		routes = append(routes, neighbor.Prefix{Network: p})
	}
	apply(b, d, "A", 1, []lsdb.Adjacency{{Peer: "D", Cost: 10}}, nil)
	apply(b, d, "D", 1, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
	firstView := d.Snapshot()
	paths, err := spf.Calculate(firstView, "A")
	if err != nil {
		b.Fatal(err)
	}
	desired, err := Select(firstView, paths)
	if err != nil {
		b.Fatal(err)
	}
	previousView := firstView
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range 64 {
			routes[j].Cost = uint32(i%9 + 1)
		}
		apply(b, d, "D", uint64(i)+2, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
		g := d.Snapshot()
		reused, ok := spf.Reuse(paths, g)
		if !ok {
			b.Fatal("stable topology refused SPF reuse")
		}
		diff := lsdb.DiffPrefixes(previousView, g)
		next, err := SelectIncremental(g, reused, desired, diff)
		if err != nil {
			b.Fatal(err)
		}
		c, _ := next.ExplainPrefix(routes[0].Network)
		if len(next.rows) != 100000 || c.Winner.Metric != uint64(11+i%9) {
			b.Fatal("incorrect incremental prefix calculation")
		}
		paths, desired, previousView = reused, next, g
	}
}

// BenchmarkPrefixBurstColdComparison re-runs the full pipeline each iteration
// so the incremental and cold numbers are directly comparable in one package.
func BenchmarkPrefixBurstColdComparison(b *testing.B) {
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
		if len(r.rows) != 100000 {
			b.Fatal("incorrect cold calculation")
		}
	}
}

// buildBurstViews materializes a fixed set of revised views up front so the
// selection benchmarks measure route evaluation alone, excluding database
// projection. The 64-prefix burst pattern repeats every viewCount revisions.
func buildBurstViews(b *testing.B, viewCount int) ([]*lsdb.GraphView, []neighbor.Prefix) {
	b.Helper()
	d := lsdb.New()
	var routes []neighbor.Prefix
	for i := range 100000 {
		p := netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
		routes = append(routes, neighbor.Prefix{Network: p})
	}
	apply(b, d, "A", 1, []lsdb.Adjacency{{Peer: "D", Cost: 10}}, nil)
	apply(b, d, "D", 1, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
	views := []*lsdb.GraphView{d.Snapshot()}
	for i := 0; i < viewCount; i++ {
		for j := range 64 {
			routes[j].Cost = uint32(i%9 + 1)
		}
		apply(b, d, "D", uint64(i)+2, []lsdb.Adjacency{{Peer: "A", Cost: 10}}, routes)
		views = append(views, d.Snapshot())
	}
	return views, routes
}

func BenchmarkSelectCold(b *testing.B) {
	const viewCount = 32
	views, _ := buildBurstViews(b, viewCount)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g := views[1+i%viewCount]
		p, err := spf.Calculate(g, "A")
		if err != nil {
			b.Fatal(err)
		}
		r, err := Select(g, p)
		if err != nil || len(r.rows) != 100000 {
			b.Fatal("incorrect cold selection")
		}
	}
}

func BenchmarkSelectIncremental(b *testing.B) {
	const viewCount = 32
	views, routes := buildBurstViews(b, viewCount)
	firstPaths, err := spf.Calculate(views[0], "A")
	if err != nil {
		b.Fatal(err)
	}
	firstDesired, err := Select(views[0], firstPaths)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	paths, desired, previousView := firstPaths, firstDesired, views[0]
	for i := 0; i < b.N; i++ {
		step := 1 + i%viewCount
		if step == 1 {
			// Restart the chain from the base view each cycle.
			paths, desired, previousView = firstPaths, firstDesired, views[0]
		}
		g := views[step]
		reused, ok := spf.Reuse(paths, g)
		if !ok {
			b.Fatal("stable topology refused SPF reuse")
		}
		diff := lsdb.DiffPrefixes(previousView, g)
		next, err := SelectIncremental(g, reused, desired, diff)
		if err != nil || len(next.rows) != 100000 {
			b.Fatal("incorrect incremental selection")
		}
		if c, _ := next.ExplainPrefix(routes[0].Network); c.Winner.Metric != uint64(11+(step-1)%9) {
			b.Fatal("incorrect incremental metric")
		}
		paths, desired, previousView = reused, next, g
	}
}
