package spf

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

func ingest(t testing.TB, d *lsdb.Database, id neighbor.RouterID, seq uint64, links ...lsdb.Adjacency) {
	t.Helper()
	rec, err := d.ApplyOrigin(lsdb.Envelope{Advertisement: lsdb.Advertisement{
		Origin: id, Version: lsdb.Version{Incarnation: 1, Sequence: seq}, ValidForMS: 30_000, Links: links,
	}}, time.Unix(150, 0))
	if err != nil || rec.Disposition != lsdb.Accepted {
		t.Fatalf("ingest %+v %v", rec, err)
	}
}

func TestSPFMatchesSimplePathOracle(t *testing.T) {
	d := lsdb.New()
	l := func(peer neighbor.RouterID, c uint32) lsdb.Adjacency { return lsdb.Adjacency{Peer: peer, Cost: c} }
	ingest(t, d, "A", 1, l("B", 1), l("C", 2))
	ingest(t, d, "B", 1, l("A", 7), l("D", 5))
	ingest(t, d, "C", 1, l("A", 1), l("D", 4))
	ingest(t, d, "D", 1, l("B", 1), l("C", 8), l("E", 3))
	ingest(t, d, "E", 1, l("D", 2))
	g := d.Snapshot()
	for _, root := range g.Nodes() {
		p, err := Calculate(g, root)
		if err != nil {
			t.Fatal(err)
		}
		for _, target := range g.Nodes() {
			if root == target {
				continue
			}
			dist, hops := enumerate(g, root, target)
			got := p.ExplainPath(target)
			if got.Distance != dist || !reflect.DeepEqual(got.FirstHops, hops) {
				t.Errorf("%s→%s SPF %+v, expected %d %v", root, target, got, dist, hops)
			}
			proof, err := p.ExplainProof(g, target)
			if err != nil || len(proof.Witnesses) != len(hops) {
				t.Errorf("%s→%s proof %+v %v", root, target, proof, err)
			}
		}
	}
}

func enumerate(g *lsdb.GraphView, root, target neighbor.RouterID) (uint64, []neighbor.RouterID) {
	dist := ^uint64(0)
	var hops []neighbor.RouterID
	visited := map[neighbor.RouterID]bool{root: true}
	var dfs func(neighbor.RouterID, neighbor.RouterID, uint64)
	dfs = func(node, first neighbor.RouterID, cost uint64) {
		if cost > dist {
			return
		}
		if node == target {
			if cost < dist {
				dist = cost
				hops = nil
			}
			hops = append(hops, first)
			return
		}
		for _, e := range g.Edges() {
			if e.From != node || visited[e.To] {
				continue
			}
			visited[e.To] = true
			hop := first
			if node == root {
				hop = e.To
			}
			dfs(e.To, hop, cost+uint64(e.Cost))
			delete(visited, e.To)
		}
	}
	dfs(root, "", 0)
	slices.Sort(hops)
	return dist, slices.Compact(hops)
}

func BenchmarkSparseEdgeRevision(b *testing.B) {
	const size = 1024
	d := lsdb.New()
	id := func(i int) neighbor.RouterID { return neighbor.RouterID(fmt.Sprintf("R%04d", i)) }
	for i := range size {
		links := []lsdb.Adjacency{{Peer: id((i + 1) % size), Cost: 5}, {Peer: id((i + size - 1) % size), Cost: 5}}
		ingest(b, d, id(i), 1, links...)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		ingest(b, d, id(1), uint64(iter)+2, lsdb.Adjacency{Peer: id(0), Cost: 5}, lsdb.Adjacency{Peer: id(2), Cost: uint32(3 + iter%2)})
		p, err := Calculate(d.Snapshot(), id(0))
		if err != nil || p.ExplainPath(id(2)).Distance != uint64(8+iter%2) {
			b.Fatal("incorrect benchmark path")
		}
		b.ReportMetric(float64(p.Stats().Scanned), "edges/op")
	}
}
