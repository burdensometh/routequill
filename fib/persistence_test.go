package fib

import (
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

// diamond builds A with equal-cost first hops B and C toward D's prefix.
func diamond(t *testing.T, d *lsdb.Database, target netip.Prefix, lowMigration bool) {
	t.Helper()
	add(t, d, "A", 1, nil,
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
	add(t, d, "B", 1, nil, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, d, "C", 1, nil, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, d, "D", 1, []neighbor.Prefix{{Network: target, LowMigration: lowMigration}},
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
}

func TestV2PersistsAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	target := netip.MustParsePrefix("198.51.100.0/24")

	store, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	db := lsdb.New()
	diamond(t, db, target, true)
	plan := planned(t, store, db)
	if plan.image.Routes[0].HashVersion != HashV2 {
		t.Fatalf("enabled route has hash version %d", plan.image.Routes[0].HashVersion)
	}
	if _, err := store.Commit(plan); err != nil {
		t.Fatal(err)
	}
	row := plan.image.Routes[0].Prefix
	before := make(map[uint16]neighbor.RouterID, 96)
	for port := uint16(12000); port < 12096; port++ {
		decision, err := store.Lookup(sampleFlow(port))
		if err != nil || !decision.Found || decision.Prefix != row {
			t.Fatalf("lookup %d: %+v %v", port, decision, err)
		}
		before[port] = decision.NextHop
	}

	// Reopen from the durable image: the same installed table must make the
	// identical flow choices with no input other than fib-v1.json.
	reopened, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	restored := reopened.Snapshot().Image()
	if restored.Routes[0].HashVersion != HashV2 {
		t.Fatalf("restored route lost v2 marker: %+v", restored.Routes[0])
	}
	for port, hop := range before {
		decision, err := reopened.Lookup(sampleFlow(port))
		if err != nil || decision.NextHop != hop {
			t.Fatalf("flow %d changed across restart: want %s got %+v %v", port, hop, decision, err)
		}
	}
	if info, err := os.Stat(filepath.Join(dir, ImageName)); err != nil || info.Size() == 0 {
		t.Fatal("v2 FIB image was not persisted")
	}
}

func TestV1PrefixKeepsModuloMappingAfterReopen(t *testing.T) {
	dir := t.TempDir()
	target := netip.MustParsePrefix("198.51.100.0/24")

	store, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	db := lsdb.New()
	diamond(t, db, target, false)
	if _, err := store.Commit(planned(t, store, db)); err != nil {
		t.Fatal(err)
	}
	snap := store.Snapshot().Image()
	if snap.Routes[0].HashVersion != 0 {
		t.Fatalf("v1 route must omit the marker, got %d", snap.Routes[0].HashVersion)
	}
	flow := sampleFlow(12000)
	first, err := store.Lookup(flow)
	if err != nil {
		t.Fatal(err)
	}
	reopened, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	again, err := reopened.Lookup(flow)
	if err != nil || again.NextHop != first.NextHop {
		t.Fatalf("v1 mapping changed: %+v %v", again, err)
	}
}

func TestV2PlanChangesWhenPolicyToggles(t *testing.T) {
	dir := t.TempDir()
	target := netip.MustParsePrefix("203.0.113.0/24")
	store, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	db := lsdb.New()
	diamond(t, db, target, false)
	v1Plan := planned(t, store, db)
	if v1Plan.Summary().Changed != 0 || v1Plan.image.Routes[0].HashVersion != 0 {
		t.Fatalf("first plan unexpected: %+v", v1Plan.Summary())
	}
	if _, err := store.Commit(v1Plan); err != nil {
		t.Fatal(err)
	}

	// Re-advertise the same prefix with the low-migration policy enabled.
	add(t, db, "D", 2, []neighbor.Prefix{{Network: target, LowMigration: true}},
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
	v2Plan := planned(t, store, db)
	if v2Plan.Summary().Changed != 1 || v2Plan.image.Routes[0].HashVersion != HashV2 {
		t.Fatalf("policy toggle did not produce one changed route: %+v", v2Plan.Summary())
	}
	if _, err := store.Commit(v2Plan); err != nil {
		t.Fatal(err)
	}
	// A further identical input is metadata-only at most, never another change.
	add(t, db, "D", 3, []neighbor.Prefix{{Network: target, LowMigration: true}},
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
	again := planned(t, store, db)
	if again.Summary().Changed != 0 {
		t.Fatalf("stable policy re-advertised as a route change: %+v", again.Summary())
	}
}

// TestV2RemovalAndAdditionThroughStore drives full plan/commit cycles so the
// installed-table lookup path honors the low-migration guarantees end to end.
func TestV2MembershipChangesThroughInstalledTable(t *testing.T) {
	dir := t.TempDir()
	target := netip.MustParsePrefix("198.51.100.0/24")
	store, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	db := lsdb.New()
	diamond(t, db, target, true)
	if _, err := store.Commit(planned(t, store, db)); err != nil {
		t.Fatal(err)
	}
	flows := make([]Flow, 0, 80)
	for port := uint16(13000); port < 13080; port++ {
		flows = append(flows, sampleFlow(port))
	}
	initial := make(map[uint16]neighbor.RouterID, len(flows))
	for _, f := range flows {
		d, err := store.Lookup(f)
		if err != nil {
			t.Fatal(err)
		}
		initial[f.SourcePort] = d.NextHop
	}

	// Fail B–D: B disappears from the ECMP vector. Flows on C must stay on C.
	add(t, db, "B", 2, nil, lsdb.Adjacency{Peer: "A", Cost: 2})
	if _, err := store.Commit(planned(t, store, db)); err != nil {
		t.Fatal(err)
	}
	for _, f := range flows {
		d, err := store.Lookup(f)
		if err != nil {
			t.Fatal(err)
		}
		if initial[f.SourcePort] == "C" && d.NextHop != "C" {
			t.Fatalf("flow %d moved off surviving hop C to %s", f.SourcePort, d.NextHop)
		}
		if d.NextHop == "B" {
			t.Fatalf("flow %d still selects removed hop B", f.SourcePort)
		}
	}

	// Restore B–D and add a new equal-cost branch A–E–D.
	add(t, db, "B", 3, nil, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, db, "E", 1, nil, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, db, "D", 2, []neighbor.Prefix{{Network: target, LowMigration: true}},
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2},
		lsdb.Adjacency{Peer: "E", Cost: 2})
	add(t, db, "A", 2, nil,
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2},
		lsdb.Adjacency{Peer: "E", Cost: 2})
	if _, err := store.Commit(planned(t, store, db)); err != nil {
		t.Fatal(err)
	}
	receivedNew := false
	for _, f := range flows {
		d, err := store.Lookup(f)
		if err != nil {
			t.Fatal(err)
		}
		if d.NextHop == "E" {
			receivedNew = true
		}
	}
	if !receivedNew {
		t.Fatal("new member E received no traffic from the flow sample")
	}
}

func TestSnapshotRejectsInvalidHashMarkers(t *testing.T) {
	target := netip.MustParsePrefix("198.51.100.0/24")
	remote := route.Candidate{Prefix: target, Metric: 3,
		Origins: []neighbor.RouterID{"D"}, NextHops: []neighbor.RouterID{"B", "C"}, HashVersion: 9}
	if err := validateCandidate(remote, "A"); err == nil {
		t.Fatal("unsupported per-prefix hash version was accepted")
	}
	local := route.Candidate{Prefix: netip.MustParsePrefix("192.0.2.0/24"), Local: true, Metric: 0,
		Origins: []neighbor.RouterID{"A"}, HashVersion: HashV2}
	if err := validateCandidate(local, "A"); err == nil {
		t.Fatal("local route with a flow hash marker was accepted")
	}
	good := route.Candidate{Prefix: target, Metric: 3,
		Origins: []neighbor.RouterID{"D"}, NextHops: []neighbor.RouterID{"B", "C"}, HashVersion: HashV2}
	if err := validateCandidate(good, "A"); err != nil {
		t.Fatalf("valid v2 remote route rejected: %v", err)
	}
}
