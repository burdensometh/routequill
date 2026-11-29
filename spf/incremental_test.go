package spf

import (
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"routequill/internal/toptest"
	"routequill/lsdb"
	"routequill/neighbor"
)

// fifo issues monotonic sequence numbers per origin against one database.
type fifo struct {
	t    testing.TB
	d    *lsdb.Database
	next map[neighbor.RouterID]uint64
}

func newFifo(t testing.TB) *fifo {
	return &fifo{t: t, d: lsdb.New(), next: make(map[neighbor.RouterID]uint64)}
}

func (f *fifo) advertise(id neighbor.RouterID, links map[neighbor.RouterID]uint32, withdraw bool) {
	f.next[id]++
	a := lsdb.Advertisement{Origin: id, Version: lsdb.Version{Incarnation: 1, Sequence: f.next[id]},
		ValidForMS: 600_000, Withdraw: withdraw}
	if !withdraw {
		for peer, cost := range links {
			a.Links = append(a.Links, lsdb.Adjacency{Peer: peer, Cost: cost})
		}
	}
	rec, err := f.d.ApplyOrigin(lsdb.Envelope{Advertisement: a}, time.Unix(100, 0))
	if err != nil || rec.Disposition != lsdb.Accepted {
		f.t.Fatalf("advertise %s: %+v %v", id, rec, err)
	}
}

func assertMatchesFull(t testing.TB, step string, inc, full *Paths) {
	t.Helper()
	if inc.Root() != full.Root() || inc.Revision() != full.Revision() {
		t.Fatalf("%s: header differs: %+v vs %+v", step, inc.Revision(), full.Revision())
	}
	ids := make(map[neighbor.RouterID]bool)
	for id := range inc.byRouter {
		ids[id] = true
	}
	for id := range full.byRouter {
		ids[id] = true
	}
	sorted := make([]neighbor.RouterID, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, id)
	}
	slices.Sort(sorted)
	for _, id := range sorted {
		got, want := inc.ExplainPath(id), full.ExplainPath(id)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: path for %s differs:\n incremental %+v\n total       %+v", step, id, got, want)
		}
	}
}

func TestIncrementalMatchesFullOnEveryRevision(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := range 12 {
		const size = 9
		ids := make([]neighbor.RouterID, size)
		for i := range ids {
			ids[i] = neighbor.RouterID(fmt.Sprintf("N%02d", i))
		}
		links := make(map[neighbor.RouterID]map[neighbor.RouterID]uint32, size)
		for _, id := range ids {
			links[id] = make(map[neighbor.RouterID]uint32)
		}
		// Start with a random connected core, then add a few chords.
		for i := 1; i < size; i++ {
			a, b := ids[rng.Intn(i)], ids[i]
			links[a][b] = uint32(1 + rng.Intn(5))
			links[b][a] = uint32(1 + rng.Intn(5))
		}
		for range 6 {
			a, b := ids[rng.Intn(size)], ids[rng.Intn(size)]
			if a == b {
				continue
			}
			links[a][b] = uint32(1 + rng.Intn(5))
			links[b][a] = uint32(1 + rng.Intn(5))
		}
		f := newFifo(t)
		live := make(map[neighbor.RouterID]bool)
		for _, id := range ids {
			live[id] = true
			f.advertise(id, links[id], false)
		}
		root := ids[0]
		before := f.d.Snapshot()
		previous, err := Calculate(before, root)
		if err != nil {
			t.Fatal(err)
		}
		for rev := range 25 {
			switch rng.Intn(4) {
			case 0: // lower or raise one direction
				a, b := ids[rng.Intn(size)], ids[rng.Intn(size)]
				if a == b || !live[a] || !live[b] {
					continue
				}
				links[a][b] = uint32(1 + rng.Intn(5))
				f.advertise(a, links[a], false)
			case 1: // remove one direction
				a, b := ids[rng.Intn(size)], ids[rng.Intn(size)]
				if a == b || !live[a] {
					continue
				}
				delete(links[a], b)
				f.advertise(a, links[a], false)
			case 2: // add a direction
				a, b := ids[rng.Intn(size)], ids[rng.Intn(size)]
				if a == b || live[a] != live[b] {
					continue
				}
				if !live[a] {
					continue
				}
				links[a][b] = uint32(1 + rng.Intn(5))
				f.advertise(a, links[a], false)
			case 3: // withdraw or revive a whole node (never the root)
				a := ids[1+rng.Intn(size-1)]
				live[a] = !live[a]
				if live[a] {
					f.advertise(a, links[a], false)
				} else {
					f.advertise(a, nil, true)
				}
			}
			after := f.d.Snapshot()
			if after.Revision() == before.Revision() {
				continue
			}
			inc, err := CalculateIncremental(previous, before, after, root)
			if err != nil {
				t.Fatalf("trial %d rev %d: %v", trial, rev, err)
			}
			full, err := Calculate(after, root)
			if err != nil {
				t.Fatal(err)
			}
			assertMatchesFull(t, fmt.Sprintf("trial %d revision %d", trial, rev), inc, full)
			previous, before = inc, after
		}
	}
}

func TestIncrementalRemovesEqualCostBranchAndKeepsFirstHopHonest(t *testing.T) {
	f := newFifo(t)
	// A→D has two equal-cost routes through B and C.
	links := map[neighbor.RouterID]map[neighbor.RouterID]uint32{
		"A": {"B": 10, "C": 10},
		"B": {"A": 10, "D": 10},
		"C": {"A": 10, "D": 10},
		"D": {"B": 10, "C": 10},
	}
	for _, id := range []neighbor.RouterID{"A", "B", "C", "D"} {
		f.advertise(id, links[id], false)
	}
	before := f.d.Snapshot()
	previous, err := Calculate(before, "A")
	if err != nil {
		t.Fatal(err)
	}
	if got := previous.ExplainPath("D"); got.Distance != 20 || !reflect.DeepEqual(got.FirstHops, []neighbor.RouterID{"B", "C"}) {
		t.Fatalf("fixture is not an equal-cost diamond: %+v", got)
	}
	// D stops claiming B, which removes only the D→B direction. A's shortest
	// distance to D is unchanged but one first hop disappears.
	delete(links["D"], "B")
	f.advertise("D", links["D"], false)
	after := f.d.Snapshot()
	inc, err := CalculateIncremental(previous, before, after, "A")
	if err != nil {
		t.Fatal(err)
	}
	full, err := Calculate(after, "A")
	if err != nil {
		t.Fatal(err)
	}
	assertMatchesFull(t, "equal-cost branch withdrawn", inc, full)
	got := inc.ExplainPath("D")
	if got.Distance != 20 || !reflect.DeepEqual(got.FirstHops, []neighbor.RouterID{"C"}) {
		t.Fatalf("distance held but first hops were not repaired: %+v", got)
	}
	// C was the only other parent of D; it must now be D's sole predecessor.
	if want := []neighbor.RouterID{"C"}; !reflect.DeepEqual(got.Predecessors, want) {
		t.Fatalf("predecessors %v, want %v", got.Predecessors, want)
	}
	// Withdrawing D's claim removes both directed pairs D→B and B→D.
	if inc.Stats().Diffed != 2 {
		t.Fatalf("expected two directed diffs, got %+v", inc.Stats())
	}
}

func TestIncrementalLowerThenRaiseConvergesEachGeneration(t *testing.T) {
	f := newFifo(t)
	links := map[neighbor.RouterID]map[neighbor.RouterID]uint32{
		"A": {"B": 10, "C": 10},
		"B": {"A": 10, "D": 10},
		"C": {"A": 10, "D": 10},
		"D": {"B": 10, "C": 10},
	}
	for _, id := range []neighbor.RouterID{"A", "B", "C", "D"} {
		f.advertise(id, links[id], false)
	}
	before := f.d.Snapshot()
	previous, err := Calculate(before, "A")
	if err != nil {
		t.Fatal(err)
	}
	// Walk the A→B direction down then back up on one edge at a time and check
	// every intermediate generation against a fresh full calculation.
	for _, cost := range []uint32{7, 3, 1, 3, 9, 10, 14} {
		links["A"]["B"] = cost
		f.advertise("A", links["A"], false)
		after := f.d.Snapshot()
		inc, err := CalculateIncremental(previous, before, after, "A")
		if err != nil {
			t.Fatal(err)
		}
		full, err := Calculate(after, "A")
		if err != nil {
			t.Fatal(err)
		}
		assertMatchesFull(t, fmt.Sprintf("A→B cost %d", cost), inc, full)
		previous, before = inc, after
	}
}

// TestSparseIncrementalCostsFewerRelaxations is the load-bearing proof for the
// request: over one fixed 1,024-node revision sequence, the incremental path
// must relax fewer directed edges than a full recalculation on every step and
// produce the identical shortest-path result.
func TestSparseIncrementalCostsFewerRelaxations(t *testing.T) {
	const size = 1024
	net, err := toptest.Build(size)
	if err != nil {
		t.Fatal(err)
	}
	ids := net.IDs()
	root := ids[0]
	before := net.Graph()
	previous, err := Calculate(before, root)
	if err != nil {
		t.Fatal(err)
	}
	if previous.stats.Scanned == 0 {
		t.Fatal("full calculation did not scan any edges")
	}
	steps := toptest.RevisionSequence(size)
	if len(steps) != 24 {
		t.Fatalf("expected a 24-step fixed script, got %d", len(steps))
	}
	t.Logf("step  change                 full_scan  inc_scan  full_exp  inc_exp")
	for i, step := range steps {
		from, to, err := net.Apply(step, i%2 == 1)
		if err != nil {
			t.Fatal(err)
		}
		after := net.Graph()
		if after.Revision() == before.Revision() {
			t.Fatalf("step %d did not change the graph", i+1)
		}
		full, err := Calculate(after, root)
		if err != nil {
			t.Fatal(err)
		}
		inc, err := CalculateIncremental(previous, before, after, root)
		if err != nil {
			t.Fatal(err)
		}
		assertMatchesFull(t, fmt.Sprintf("step %d", i+1), inc, full)
		if inc.stats.Scanned >= full.stats.Scanned {
			t.Fatalf("step %d relaxed %d edges, full relaxation %d", i+1, inc.stats.Scanned, full.stats.Scanned)
		}
		if inc.stats.Expanded >= full.stats.Expanded {
			t.Fatalf("step %d expanded %d nodes, full expansion %d", i+1, inc.stats.Expanded, full.stats.Expanded)
		}
		if inc.Revision() != full.Revision() {
			t.Fatalf("step %d revision mismatch", i+1)
		}
		t.Logf("%4d  %-20s %9d  %8d  %8d  %7d", i+1, fmt.Sprintf("%s→%s", from, to),
			full.stats.Scanned, inc.stats.Scanned, full.stats.Expanded, inc.stats.Expanded)
		previous, before = inc, after
	}
}

// TestSparseBranchWithdrawalKeepsDistanceRepairsFirstHop removes an equal-cost
// input at 1,024-node scale. The distance to the affected tail does not move,
// yet its first hop must change to the surviving branch.
func TestSparseBranchWithdrawalKeepsDistanceRepairsFirstHop(t *testing.T) {
	const size = 1024
	net, err := toptest.Build(size)
	if err != nil {
		t.Fatal(err)
	}
	ids := net.IDs()
	root := ids[0]
	// Add a chord R0001–R0126 that is not on R0000's cheapest entry to the
	// block, then withdraw it: distances to R0126.. stay but predecessors and
	// possibly first hops must be recomputed.
	before := net.Graph()
	previous, err := Calculate(before, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := net.SetCost(ids[1], ids[126], 3); err != nil {
		t.Fatal(err)
	}
	added := net.Graph()
	mid, err := CalculateIncremental(previous, before, added, root)
	if err != nil {
		t.Fatal(err)
	}
	fullAdded, err := Calculate(added, root)
	if err != nil {
		t.Fatal(err)
	}
	assertMatchesFull(t, "branch added", mid, fullAdded)
	if err := net.Remove(ids[1], ids[126]); err != nil {
		t.Fatal(err)
	}
	after := net.Graph()
	full, err := Calculate(after, root)
	if err != nil {
		t.Fatal(err)
	}
	inc, err := CalculateIncremental(mid, added, after, root)
	if err != nil {
		t.Fatal(err)
	}
	assertMatchesFull(t, "branch withdrawn", inc, full)
	for _, id := range ids[120:130] {
		if inc.ExplainPath(id).Distance != previous.ExplainPath(id).Distance {
			t.Fatalf("%s distance moved after removing an unused branch", id)
		}
	}
	if inc.stats.Scanned >= full.stats.Scanned {
		t.Fatalf("withdrawal relaxed %d edges, full relaxation %d", inc.stats.Scanned, full.stats.Scanned)
	}
}

// BenchmarkSparseIncrementalRevision compares the same 1,024-node revision
// sequence against a full calculation. The edge metric is the exact count of
// relaxed directed edges; the node metric counts expanded nodes.
func BenchmarkSparseIncrementalRevision(b *testing.B) {
	const size = 1024
	net, err := toptest.Build(size)
	if err != nil {
		b.Fatal(err)
	}
	ids := net.IDs()
	root := ids[0]
	before := net.Graph()
	previous, err := Calculate(before, root)
	if err != nil {
		b.Fatal(err)
	}
	steps := toptest.RevisionSequence(size)
	b.ReportAllocs()
	b.ResetTimer()
	var incEdges, fullEdges, incNodes, fullNodes int
	for iter := 0; iter < b.N; iter++ {
		i := iter % len(steps)
		if _, _, err := net.Apply(steps[i], i%2 == 1); err != nil {
			b.Fatal(err)
		}
		after := net.Graph()
		full, err := Calculate(after, root)
		if err != nil {
			b.Fatal(err)
		}
		inc, err := CalculateIncremental(previous, before, after, root)
		if err != nil {
			b.Fatal(err)
		}
		if inc.ExplainPath(ids[size-1]).Distance != full.ExplainPath(ids[size-1]).Distance {
			b.Fatal("incremental answer diverged")
		}
		incEdges += inc.stats.Scanned
		fullEdges += full.stats.Scanned
		incNodes += inc.stats.Expanded
		fullNodes += full.stats.Expanded
		previous, before = inc, after
	}
	// Report the average actual relaxation and expansion counts per revision
	// so the two pipelines can be compared side by side. These are counts, not
	// timings, so they stay meaningful with -benchtime=1x.
	b.ReportMetric(float64(incEdges)/float64(b.N), "inc_edges/op")
	b.ReportMetric(float64(fullEdges)/float64(b.N), "full_edges/op")
	b.ReportMetric(float64(incNodes)/float64(b.N), "inc_nodes/op")
	b.ReportMetric(float64(fullNodes)/float64(b.N), "full_nodes/op")
}
