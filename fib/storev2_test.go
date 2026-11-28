package fib

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
	"routequill/spf"
)

// sharedGroupDB builds a database where two remote prefixes share exactly the
// same ordered ECMP first-hop vector, and a third prefix uses a single hop.
func sharedGroupDB(t testing.TB) *lsdb.Database {
	t.Helper()
	d := lsdb.New()
	p1 := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/24")}
	p2 := neighbor.Prefix{Network: netip.MustParsePrefix("203.0.113.0/24")}
	p3 := neighbor.Prefix{Network: netip.MustParsePrefix("192.0.2.0/24")}
	// A reaches B and C over equal-cost links, so both are first hops.
	add(t, d, "A", 1, nil,
		lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{p1, p2}, lsdb.Adjacency{Peer: "A", Cost: 2})
	add(t, d, "C", 1, []neighbor.Prefix{p1, p2, p3}, lsdb.Adjacency{Peer: "A", Cost: 2})
	return d
}

// desiredCandidates runs the real SPF and selection pipeline for the database.
func desiredCandidates(t testing.TB, d *lsdb.Database, root neighbor.RouterID) (*lsdb.GraphView, []route.Candidate) {
	t.Helper()
	g := d.Snapshot()
	paths, err := spf.Calculate(g, root)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := route.Select(g, paths)
	if err != nil {
		t.Fatal(err)
	}
	return g, desired.Candidates()
}

func TestV2SharesGroupsByOrderedMembers(t *testing.T) {
	s, _, err := Open(t.TempDir(), "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	d := sharedGroupDB(t)
	rec, err := s.Commit(planned(t, s, d))
	if err != nil || rec.Generation != 1 {
		t.Fatalf("commit: %+v %v", rec, err)
	}
	snap := s.Snapshot()
	if snap.Version() != 2 {
		t.Fatalf("new installs must use the v2 image, got version %d", snap.Version())
	}
	groups := snap.Groups()
	// The two ECMP prefixes share one ordered [C B] group; the single-hop
	// prefix gets its own [C] group.
	byMembers := map[string]uint32{}
	for _, g := range groups {
		key := ""
		for _, m := range g.Members {
			key += string(m) + ","
		}
		if _, dup := byMembers[key]; dup {
			t.Fatalf("duplicate group for ordered vector %s", key)
		}
		byMembers[key] = g.ID
	}
	sharedID, ok := byMembers["C,B,"]
	if !ok {
		t.Fatalf("shared ECMP group missing: %+v", groups)
	}
	singleID, ok := byMembers["C,"]
	if !ok {
		t.Fatalf("single-hop group missing: %+v", groups)
	}
	if sharedID == singleID {
		t.Fatal("distinct vectors collapsed into one group")
	}
	// Reference counting: both ECMP prefixes point at the shared group.
	if n, ok := snap.GroupRefs(sharedID); !ok || n != 2 {
		t.Fatalf("shared group refs = %d, want 2", n)
	}
	if n, _ := snap.GroupRefs(singleID); n != 1 {
		t.Fatalf("single-hop group refs = %d, want 1", n)
	}
	// The on-disk v2 image carries the group table and group references.
	img := snap.ImageV2()
	if img.Version != 2 || img.HashVersion != HashV2 || len(img.Groups) != len(groups) {
		t.Fatalf("bad v2 image header: %+v", img)
	}
	remote := 0
	for _, r := range img.Routes {
		if !r.Local {
			remote++
			if r.GroupID == 0 {
				t.Fatalf("remote route %s has no group reference", r.Prefix)
			}
		} else if r.GroupID != 0 {
			t.Fatalf("local route %s must not reference a group", r.Prefix)
		}
	}
	if remote != 3 {
		t.Fatalf("remote routes = %d, want 3", remote)
	}
}

func TestV2LookupMatchesV1FlowSelection(t *testing.T) {
	dir := t.TempDir()
	d := sharedGroupDB(t)
	g, rows := desiredCandidates(t, d, "A")

	// Start from a real on-disk legacy v1 image, the way an upgraded node finds it.
	v1Image := ImageV1{Version: 1, Router: "A", Generation: 1, Source: g.Revision(),
		Watermarks: g.Watermarks(), HashVersion: HashV1,
		Install: Summary{Added: len(rows)}, Routes: rows}
	digest, err := checkDigest(v1Image)
	if err != nil {
		t.Fatal(err)
	}
	v1Image.Digest = digest
	if _, err := lsdb.ReplaceJSON(filepath.Join(dir, ImageName), nil, v1Image); err != nil {
		t.Fatal(err)
	}

	// Open recovers the legacy v1 image; a changed source then drives the first
	// v2 publication through the normal commit path.
	store, rec, err := Open(dir, "A", Hooks{})
	if err != nil || !rec.Recovered || store.Snapshot().Version() != 1 {
		t.Fatalf("v1 recovery: %+v %v", rec, err)
	}
	v1Snap := store.Snapshot()
	add(t, d, "B", 2, []neighbor.Prefix{
		{Network: netip.MustParsePrefix("198.51.100.0/24")},
		{Network: netip.MustParsePrefix("203.0.113.0/24")},
	}, lsdb.Adjacency{Peer: "A", Cost: 2})
	if _, err := store.Commit(planned(t, store, d)); err != nil {
		t.Fatal(err)
	}
	migrated := store.Snapshot()
	if migrated.Version() != 2 {
		t.Fatal("migration did not produce a v2 image")
	}
	// The forwarding-relevant routes are unchanged, so every flow keeps the
	// exact member it selected under the inline v1 vector.
	for _, row := range rows {
		if row.Local {
			continue
		}
		for _, flow := range probeFlows(128) {
			flow = flowWithDest(flow, row.Prefix)
			old, err := v1Snap.Lookup(flow)
			if err != nil {
				t.Fatal(err)
			}
			now, err := migrated.Lookup(flow)
			if err != nil {
				t.Fatal(err)
			}
			if !old.Found || old.Prefix != row.Prefix {
				t.Fatalf("fixture flow missed prefix %s", row.Prefix)
			}
			if now.Prefix != old.Prefix || now.NextHop != old.NextHop {
				t.Fatalf("flow to %s changed member: v1=%s v2=%s",
					row.Prefix, old.NextHop, now.NextHop)
			}
		}
	}
}

// reversedV2Image constructs a valid v2 image with two prefixes over the same
// member set in opposite orders. Real SPF output never produces this pair
// (orderHops is deterministic for a given member set), so it is built directly
// to prove the grouping rule itself is order-sensitive.
func reversedV2Image(t *testing.T) ImageV2 {
	t.Helper()
	g, rows := desiredCandidates(t, sharedGroupDB(t), "A")
	candidates := make([]route.Candidate, 0, 4)
	for _, c := range rows {
		if c.Prefix.String() == "192.0.2.0/24" {
			continue
		}
		candidates = append(candidates, c)
	}
	// Add a third prefix whose members are the shared vector reversed.
	rev := route.CloneCandidate(candidates[0])
	rev.Prefix = netip.MustParsePrefix("198.18.0.0/24")
	rev.NextHops = []neighbor.RouterID{}
	for i := len(candidates[0].NextHops) - 1; i >= 0; i-- {
		rev.NextHops = append(rev.NextHops, candidates[0].NextHops[i])
	}
	candidates = append([]route.Candidate{candidates[0], candidates[1], rev}, candidates[2:]...)
	// Re-sort into canonical prefix order.
	sortCandidates(candidates)
	img := buildImageV2("A", 1, g.Revision(), g.Watermarks(), Summary{Added: len(candidates)}, candidates)
	digest, err := checkDigestV2(img)
	if err != nil {
		t.Fatal(err)
	}
	img.Digest = digest
	return img
}

func TestReversedMembersAreDistinctGroups(t *testing.T) {
	img := reversedV2Image(t)
	snap, err := snapshotV2(img)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Groups()) != 2 {
		t.Fatalf("expected 2 order-sensitive groups, got %+v", snap.Groups())
	}
	var forward, reversed route.Candidate
	for _, c := range snap.candidates {
		if len(c.NextHops) == 2 && c.NextHops[0] == "B" && c.NextHops[1] == "C" {
			forward = c
		}
		if len(c.NextHops) == 2 && c.NextHops[0] == "C" && c.NextHops[1] == "B" {
			reversed = c
		}
	}
	if forward.Prefix.Bits() == 0 || reversed.Prefix.Bits() == 0 {
		t.Fatalf("fixture missing both orderings: %+v", snap.candidates)
	}
	// Positional hashing must distinguish the two stored orders on some flow.
	different := false
	for _, flow := range probeFlows(256) {
		a, _ := snap.Lookup(flowWithDest(flow, forward.Prefix))
		b, _ := snap.Lookup(flowWithDest(flow, reversed.Prefix))
		if a.Found && b.Found && a.NextHop != b.NextHop {
			different = true
			break
		}
	}
	if !different {
		t.Fatal("reversed-order group never selected a different member")
	}
}

func TestReversedGroupRejectedIfCollided(t *testing.T) {
	img := reversedV2Image(t)
	// The reversed-order prefix owns group 1 ([B C]); repoint it at group 2
	// ([C B]), which a forward-order prefix already uses. Recompute the digest
	// so the structural validator, not the checksum guard, must reject it.
	var reversed *RouteV2
	for i := range img.Routes {
		if img.Routes[i].Prefix.String() == "198.18.0.0/24" {
			reversed = &img.Routes[i]
		}
	}
	if reversed == nil {
		t.Fatal("reversed-order prefix missing from fixture")
	}
	if reversed.GroupID != 1 {
		t.Fatalf("fixture changed: reversed group = %d, want 1", reversed.GroupID)
	}
	reversed.GroupID = 2
	digest, err := checkDigestV2(img)
	if err != nil {
		t.Fatal(err)
	}
	img.Digest = digest
	if _, err := snapshotV2(img); err == nil {
		t.Fatal("image with a group covering two different ordered vectors was accepted")
	}
}

func TestWithdrawOnePrefixKeepsSharedGroupForOthers(t *testing.T) {
	dir := t.TempDir()
	s, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	d := sharedGroupDB(t)
	if _, err := s.Commit(planned(t, s, d)); err != nil {
		t.Fatal(err)
	}
	before := s.Snapshot()
	var sharedID uint32
	for _, g := range before.Groups() {
		if len(g.Members) == 2 {
			sharedID = g.ID
		}
	}
	if sharedID == 0 {
		t.Fatal("shared ECMP group not found")
	}
	if n, _ := before.GroupRefs(sharedID); n != 2 {
		t.Fatalf("shared group starts with %d refs, want 2", n)
	}
	// Withdraw one of the two prefixes sharing the group (198.51.100.0/24 is
	// announced by both B and C) by re-advertising both origins without it.
	withdrawn := netip.MustParsePrefix("198.51.100.0/24")
	add(t, d, "B", 2, []neighbor.Prefix{{Network: netip.MustParsePrefix("203.0.113.0/24")}},
		lsdb.Adjacency{Peer: "A", Cost: 2})
	add(t, d, "C", 2, []neighbor.Prefix{
		{Network: netip.MustParsePrefix("203.0.113.0/24")},
		{Network: netip.MustParsePrefix("192.0.2.0/24")},
	}, lsdb.Adjacency{Peer: "A", Cost: 2})
	rec, err := s.Commit(planned(t, s, d))
	if err != nil || rec.Removed != 1 {
		t.Fatalf("withdraw commit: %+v %v", rec, err)
	}
	after := s.Snapshot()
	if _, found := after.Exact(withdrawn); found {
		t.Fatal("withdrawn prefix survived in the installed table")
	}
	if n, ok := after.GroupRefs(sharedID); !ok || n != 1 {
		t.Fatalf("shared group refs after withdraw = %d, want 1", n)
	}
	// The surviving prefix still resolves through the same ordered members.
	c, found := after.Exact(netip.MustParsePrefix("203.0.113.0/24"))
	if !found || len(c.NextHops) != 2 || c.NextHops[0] != "C" || c.NextHops[1] != "B" {
		t.Fatalf("surviving prefix lost its shared group: %+v", c)
	}
	// Withdraw the last user: its group must be reaped from the table.
	add(t, d, "B", 3, nil, lsdb.Adjacency{Peer: "A", Cost: 2})
	add(t, d, "C", 3, []neighbor.Prefix{{Network: netip.MustParsePrefix("192.0.2.0/24")}},
		lsdb.Adjacency{Peer: "A", Cost: 2})
	if _, err := s.Commit(planned(t, s, d)); err != nil {
		t.Fatal(err)
	}
	final := s.Snapshot()
	if _, ok := final.GroupRefs(sharedID); ok {
		t.Fatal("group survived its last referencing prefix")
	}
	for _, g := range final.Groups() {
		if g.ID == sharedID {
			t.Fatal("unreferenced group was not reaped")
		}
	}
}

func TestLegacyV1FileRemainsRecoverableAndUntouched(t *testing.T) {
	dir := t.TempDir()
	d := sharedGroupDB(t)
	g, rows := desiredCandidates(t, d, "A")
	img := ImageV1{Version: 1, Router: "A", Generation: 4, Source: g.Revision(),
		Watermarks: g.Watermarks(), HashVersion: HashV1,
		Install: Summary{Added: len(rows)}, Routes: rows}
	digest, err := checkDigest(img)
	if err != nil {
		t.Fatal(err)
	}
	img.Digest = digest
	v1Path := filepath.Join(dir, ImageName)
	if _, err := lsdb.ReplaceJSON(v1Path, nil, img); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(v1Path)
	if err != nil {
		t.Fatal(err)
	}
	// Open recovers the v1 image even though no v2 image exists yet.
	store, rec, err := Open(dir, "A", Hooks{})
	if err != nil || !rec.Recovered || rec.Generation != 4 || store.Snapshot().Version() != 1 {
		t.Fatalf("v1 recovery: %+v %v", rec, err)
	}
	// A new source drives the migration; publishing v2 must not overwrite or
	// delete the legacy v1 file.
	add(t, d, "B", 2, []neighbor.Prefix{
		{Network: netip.MustParsePrefix("198.51.100.0/24")},
		{Network: netip.MustParsePrefix("203.0.113.0/24")},
	}, lsdb.Adjacency{Peer: "A", Cost: 2})
	if _, err := store.Commit(planned(t, store, d)); err != nil {
		t.Fatal(err)
	}
	kept, err := os.ReadFile(v1Path)
	if err != nil {
		t.Fatalf("legacy v1 file disappeared: %v", err)
	}
	if string(kept) != string(original) {
		t.Fatal("legacy v1 file was modified during the v2 migration")
	}
	if _, err := os.Stat(filepath.Join(dir, ImageNameV2)); err != nil {
		t.Fatalf("v2 image not published: %v", err)
	}
	// Reopen prefers v2 while the v1 file remains independently readable.
	reopened, rec, err := Open(dir, "A", Hooks{})
	if err != nil || !rec.Recovered || reopened.Snapshot().Version() != 2 {
		t.Fatalf("reopen: %+v %v", rec, err)
	}
	legacyFile, err := os.Open(v1Path)
	if err != nil {
		t.Fatal(err)
	}
	defer legacyFile.Close()
	legacy, err := Restore(legacyFile)
	if err != nil || legacy.Version() != 1 || legacy.Generation() != 4 {
		t.Fatalf("standalone v1 restore: %+v %v", legacy, err)
	}
}

func TestInterruptedV2SwitchKeepsOneCompleteTable(t *testing.T) {
	dir := t.TempDir()
	stopBefore, stopAfter := false, false
	s, _, err := Open(dir, "A", Hooks{
		BeforePublish: func(Receipt) error {
			if stopBefore {
				return errors.New("stop before replacement")
			}
			return nil
		},
		AfterPublish: func(Receipt) error {
			if stopAfter {
				return errors.New("confirmation interrupted")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	d := sharedGroupDB(t)
	first, err := s.Commit(planned(t, s, d))
	if err != nil || first.Generation != 1 {
		t.Fatalf("first commit: %+v %v", first, err)
	}
	// Change the view so a second generation with a rebuilt group table exists.
	add(t, d, "B", 2, []neighbor.Prefix{{Network: netip.MustParsePrefix("203.0.113.0/24")}},
		lsdb.Adjacency{Peer: "A", Cost: 2})
	plan := planned(t, s, d)

	stopBefore = true
	if _, err := s.Commit(plan); err == nil {
		t.Fatal("interrupted pre-rename commit succeeded")
	}
	reopened, rec, err := Open(dir, "A", Hooks{})
	if err != nil || rec.Generation != first.Generation || rec.Digest != first.Digest {
		t.Fatalf("old complete table not preserved: %+v %v", rec, err)
	}
	if reopened.Snapshot().Version() != 2 {
		t.Fatal("first-generation table should already be v2")
	}
	// After the rename the file is the complete new table even if confirmation fails.
	stopBefore, stopAfter = false, true
	next, err := s.Commit(plan)
	if err != nil || next.Warning == "" || next.Generation != 2 {
		t.Fatalf("post-rename interruption: %+v %v", next, err)
	}
	again, rec, err := Open(dir, "A", Hooks{})
	if err != nil || rec.Generation != 2 || rec.Digest != next.Digest {
		t.Fatalf("new complete table not recovered: %+v %v", rec, err)
	}
	snap := again.Snapshot()
	if snap.Version() != 2 {
		t.Fatal("recovered table is not the v2 image")
	}
	got, err := snap.Lookup(f("203.0.113.9"))
	if err != nil || !got.Found {
		t.Fatalf("recovered v2 lookup wrong: %+v %v", got, err)
	}
}

func TestV2FileRoundTripsThroughRestore(t *testing.T) {
	dir := t.TempDir()
	s, _, err := Open(dir, "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(planned(t, s, sharedGroupDB(t))); err != nil {
		t.Fatal(err)
	}
	image, err := os.Open(filepath.Join(dir, ImageNameV2))
	if err != nil {
		t.Fatal(err)
	}
	defer image.Close()
	restored, err := Restore(image)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Version() != 2 || restored.Generation() != 1 {
		t.Fatalf("restore version: %d", restored.Version())
	}
	live := s.Snapshot()
	if live.Digest() != restored.Digest() || len(live.Groups()) != len(restored.Groups()) {
		t.Fatal("restored v2 image differs from the live snapshot")
	}
	got, err := restored.Lookup(f("198.51.100.7"))
	if err != nil || !got.Found {
		t.Fatalf("restored lookup: %+v %v", got, err)
	}
}

func TestV2RejectsDanglingGroupReference(t *testing.T) {
	img := reversedV2Image(t)
	img.Routes[0].GroupID = uint32(len(img.Groups) + 9)
	digest, err := checkDigestV2(img)
	if err != nil {
		t.Fatal(err)
	}
	img.Digest = digest
	if _, err := snapshotV2(img); err == nil {
		t.Fatal("dangling group reference was accepted")
	}
}

func TestV2RejectsUnreferencedGroup(t *testing.T) {
	img := reversedV2Image(t)
	img.Groups = append(img.Groups, GroupV2{ID: uint32(len(img.Groups) + 1), Members: []neighbor.RouterID{"D"}})
	digest, err := checkDigestV2(img)
	if err != nil {
		t.Fatal(err)
	}
	img.Digest = digest
	if _, err := snapshotV2(img); err == nil {
		t.Fatal("unreferenced group was accepted")
	}
}

// --- helpers ---

func prefix198() netip.Prefix    { return netip.MustParsePrefix("198.51.100.0/24") }
func prefix203() netip.Prefix    { return netip.MustParsePrefix("203.0.113.0/24") }
func adjacencyA() lsdb.Adjacency { return lsdb.Adjacency{Peer: "A", Cost: 2} }

func TestNoChangeStaysDigestStableAcrossV1V2(t *testing.T) {
	dir := t.TempDir()
	d := sharedGroupDB(t)
	g, rows := desiredCandidates(t, d, "A")
	// Seed a legacy v1 image on disk.
	img := ImageV1{Version: 1, Router: "A", Generation: 7, Source: g.Revision(),
		Watermarks: g.Watermarks(), HashVersion: HashV1,
		Install: Summary{Added: len(rows)}, Routes: rows}
	digest, _ := checkDigest(img)
	img.Digest = digest
	if _, err := lsdb.ReplaceJSON(filepath.Join(dir, ImageName), nil, img); err != nil {
		t.Fatal(err)
	}
	store, rec, err := Open(dir, "A", Hooks{})
	if err != nil || !rec.Recovered {
		t.Fatalf("open: %+v %v", rec, err)
	}
	// Same source view -> NoChange plan, even though the live image is still v1.
	plan := planned(t, store, d)
	if !plan.Summary().NoChange {
		t.Fatalf("expected no-change plan, got %+v", plan.Summary())
	}
	receipt, err := store.Commit(plan)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Generation != 7 || receipt.Digest != digest {
		t.Fatalf("no-change receipt drifted: gen=%d digest match=%v",
			receipt.Generation, receipt.Digest == digest)
	}
	// No v2 file should have been written by a no-change commit.
	if _, err := os.Stat(filepath.Join(dir, ImageNameV2)); !os.IsNotExist(err) {
		t.Fatal("no-change commit wrote a v2 file")
	}
	// After a real change publishes v2, a later no-change plan keeps its identity.
	add(t, d, "B", 2, []neighbor.Prefix{
		{Network: prefix198()}, {Network: prefix203()},
	}, adjacencyA())
	changePlan := planned(t, store, d)
	if changePlan.Summary().NoChange {
		t.Fatal("expected a changing plan")
	}
	v2Receipt, err := store.Commit(changePlan)
	if err != nil {
		t.Fatal(err)
	}
	again := planned(t, store, d)
	if !again.Summary().NoChange {
		t.Fatalf("second plan should be no-change, got %+v", again.Summary())
	}
	stable, err := store.Commit(again)
	if err != nil || stable.Digest != v2Receipt.Digest || stable.Generation != v2Receipt.Generation {
		t.Fatalf("v2 no-change receipt drifted: %+v %v", stable, err)
	}
}

func sortCandidates(rows []route.Candidate) {
	for i := range rows {
		for j := i + 1; j < len(rows); j++ {
			if route.ComparePrefix(rows[j].Prefix, rows[i].Prefix) < 0 {
				rows[i], rows[j] = rows[j], rows[i]
			}
		}
	}
}

func probeFlows(n int) []Flow {
	flows := make([]Flow, 0, n)
	for i := range n {
		flows = append(flows, Flow{
			Source:      netip.MustParseAddr("192.0.2.1"),
			Destination: netip.MustParseAddr("198.51.100.7"),
			SourcePort:  uint16(2000 + i),
			DestPort:    3000,
			Protocol:    17,
		})
	}
	return flows
}

func flowWithDest(flow Flow, p netip.Prefix) Flow {
	out := flow
	out.Destination = p.Addr().Next()
	return out
}
