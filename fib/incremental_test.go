package fib

import (
	"reflect"
	"testing"

	"routequill/internal/toptest"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
	"routequill/spf"
)

// planFrom runs the same pipeline the node does and returns the desired routes.
func planFrom(t testing.TB, g *lsdb.GraphView, root neighbor.RouterID, p *spf.Paths) (*route.Desired, error) {
	t.Helper()
	return route.Select(g, p)
}

// TestIncrementalInstalledImageMatchesFullRewrite is the installed-FIB half of
// the proof: over the same fixed 1,024-node revision sequence, the incremental
// SPF product must produce byte-identical installed routes to a full SPF run,
// while relaxing fewer directed edges. Because FIB images dedupe to the same
// Generation for identical routes, the test also asserts the installed image
// hash and generation agree across both pipelines.
func TestIncrementalInstalledImageMatchesFullRewrite(t *testing.T) {
	const size = 1024
	net, err := toptest.Build(size)
	if err != nil {
		t.Fatal(err)
	}
	ids := net.IDs()
	root := ids[0]
	steps := toptest.RevisionSequence(size)

	before := net.Graph()
	fullPrev, err := spf.Calculate(before, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planFrom(t, before, root, fullPrev); err != nil {
		t.Fatal(err)
	}
	incPrev := fullPrev

	store, _, err := Open("", root, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	var totalInc, totalFull int
	for i, step := range steps {
		_, _, err := net.Apply(step, i%2 == 1)
		if err != nil {
			t.Fatal(err)
		}
		after := net.Graph()
		full, err := spf.Calculate(after, root)
		if err != nil {
			t.Fatal(err)
		}
		inc, err := spf.CalculateIncremental(incPrev, before, after, root)
		if err != nil {
			t.Fatal(err)
		}
		if inc.Stats().Scanned >= full.Stats().Scanned {
			t.Fatalf("step %d relaxed %d edges, full relaxation %d", i+1, inc.Stats().Scanned, full.Stats().Scanned)
		}
		if inc.Stats().Expanded >= full.Stats().Expanded {
			t.Fatalf("step %d expanded %d nodes, full expansion %d", i+1, inc.Stats().Expanded, full.Stats().Expanded)
		}
		if inc.Stats().Scanned > full.Stats().Scanned/2 {
			t.Fatalf("step %d relaxed more than half the full set: %d of %d",
				i+1, inc.Stats().Scanned, full.Stats().Scanned)
		}
		fullDesired, err := planFrom(t, after, root, full)
		if err != nil {
			t.Fatal(err)
		}
		incDesired, err := planFrom(t, after, root, inc)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(fullDesired.Candidates(), incDesired.Candidates()) {
			t.Fatalf("step %d desired routes differ:\n full %+v\n inc  %+v", i+1,
				fullDesired.Candidates(), incDesired.Candidates())
		}
		// Plan and commit the incremental image, then plan the full one against
		// the same base. Identical inputs must yield identical images.
		incPlan, err := store.BuildPlan(incDesired, after)
		if err != nil {
			t.Fatal(err)
		}
		fullPlan, err := store.BuildPlan(fullDesired, after)
		if err != nil {
			t.Fatal(err)
		}
		if incPlan.Generation() != fullPlan.Generation() || incPlan.Summary() != fullPlan.Summary() {
			t.Fatalf("step %d generation/summary differ: %+v vs %+v", i+1, incPlan.Summary(), fullPlan.Summary())
		}
		incImage := incPlan.image
		fullImage := fullPlan.image
		if incImage.Digest != fullImage.Digest || !reflect.DeepEqual(incImage.Routes, fullImage.Routes) {
			t.Fatalf("step %d installed images differ", i+1)
		}
		if _, err := store.Commit(incPlan); err != nil {
			t.Fatal(err)
		}
		totalInc += inc.Stats().Scanned
		totalFull += full.Stats().Scanned
		incPrev, before = inc, after
	}
	t.Logf("fixed %d-step sequence: incremental relaxed %d directed edges, full rewrote %d",
		len(steps), totalInc, totalFull)
	if totalInc >= totalFull {
		t.Fatalf("incremental total %d not below full %d", totalInc, totalFull)
	}
	// The installed table after the sequence equals a table built from a single
	// full run against the final view.
	finalView := net.Graph()
	finalFull, err := spf.Calculate(finalView, root)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := planFrom(t, finalView, root, finalFull)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := store.BuildPlan(desired, finalView)
	if err != nil {
		t.Fatal(err)
	}
	installed := store.Snapshot()
	if installed == nil || plan.image.Digest != installed.Digest() {
		t.Fatalf("installed image does not match a full rebuild from the final view")
	}
}
