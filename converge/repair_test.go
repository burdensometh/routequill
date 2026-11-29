package converge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

func prefix32(i int) netip.Prefix {
	return netip.MustParsePrefix(fmt.Sprintf("198.51.%d.%d/32", i/254, 1+(i%254)))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// repairConfig keeps hello/hold short so adjacencies form quickly, while
// refresh is long enough that the periodic inventory never interferes with the
// repair accounting observed by the test.
func repairConfig(prefixes int) neighbor.Config {
	cfg := neighbor.Config{Version: 1, HelloMS: 20, HoldMS: 200, RefreshMS: 600_000, LifetimeMS: 1_800_000,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B"}},
		Links:   []neighbor.Link{{A: "A", B: "B", AToB: 4, BToA: 7}}}
	for i := range prefixes {
		cfg.Routers[1].Prefixes = append(cfg.Routers[1].Prefixes, neighbor.Prefix{
			Network: prefix32(i), Cost: 3})
	}
	return cfg
}

func TestRepairOnlySendsLaggingOriginsAndAccountsDelivery(t *testing.T) {
	cfg := repairConfig(256)
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})

	eventually(t, func() bool {
		return a.Status().Settled && b.Status().Settled &&
			len(a.Status().Watermarks) == 2 && len(b.Status().Watermarks) == 2
	})

	// The cold-start exchange is driven entirely by inventories and repairs:
	// every repair that was queued was also delivered, and each carried bytes.
	// The startup inventories can overlap while the session is still filling,
	// so a missing origin may be requested more than once; the receiver then
	// classifies the duplicate content rather than creating another revision.
	viewA := a.Advertisements()
	viewB := b.Advertisements()
	for name, v := range map[string]SyncView{"A": viewA.Sync, "B": viewB.Sync} {
		if v.InventoriesReceived == 0 {
			t.Fatalf("node %s received no inventory", name)
		}
		if v.RepairsQueued == 0 || v.RepairsDelivered != v.RepairsQueued {
			t.Fatalf("node %s repair accounting = %+v, want every queued repair delivered", name, v)
		}
		if v.RepairBytesQueued == 0 || v.RepairBytesDelivered != v.RepairBytesQueued {
			t.Fatalf("node %s repair byte accounting = %+v, want queued and delivered bytes aligned", name, v)
		}
	}
	if viewA.Sync.Accepted != 2 || viewB.Sync.Accepted != 2 {
		t.Fatalf("each node should accept its own origin plus one peer repair: A %+v B %+v", viewA.Sync, viewB.Sync)
	}
	if viewA.Sync.Duplicate+viewB.Sync.Duplicate == 0 {
		t.Fatal("overlapping startup inventories should produce at least one duplicate disposition")
	}
	queuedBefore := viewA.Sync.RepairBytesQueued
	repairsBefore := viewA.Sync.RepairsQueued
	deliveredBefore := viewA.Sync.RepairsDelivered

	// Force another inventory now that both sides hold the same high watermarks.
	// A nearly synchronized inventory must produce no repair advertisement and
	// must not copy any repair bytes.
	if err := a.RequestInventory(testContext(t), "B"); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		return b.Advertisements().Sync.InventoriesReceived >= viewB.Sync.InventoriesReceived+1
	})
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if view := a.Advertisements().Sync; view.RepairsQueued != repairsBefore ||
			view.RepairBytesQueued != queuedBefore || view.RepairsDelivered != deliveredBefore {
			t.Fatalf("up-to-date inventory generated a repair: %+v", view)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRepairDeliversConsistentVersionAndBody(t *testing.T) {
	cfg := repairConfig(64)
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	eventually(t, func() bool { return a.Status().Settled && b.Status().Settled })

	// B publishes a newer version of its own origin; A must accept the repair
	// carrying that exact version together with its matching body. Record the
	// version A currently holds so the wait observes the post-change revision
	// rather than an earlier refresh at the same sequence number.
	before, ok := a.db.Watermark("B")
	if !ok {
		t.Fatal("A has no B watermark before the change")
	}
	change := LocalChange{Action: "cost", Peer: "A", Cost: 42}
	if _, err := b.Change(testContext(t), change); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		mark, ok := a.db.Watermark("B")
		return ok && mark.Live && mark.Version.Compare(before.Version) > 0
	})
	mark, _ := a.db.Watermark("B")
	if mark.Version.Incarnation == 0 {
		t.Fatal("missing B watermark after update")
	}
	// Present A's own origin at its current high watermark so it is not treated
	// as missing; only B is one version behind in this inventory.
	peer := a.db.Snapshot().Watermarks()
	for i, w := range peer {
		if w.Origin == "B" {
			peer[i].Version = lsdb.Version{Incarnation: mark.Version.Incarnation, Sequence: mark.Version.Sequence - 1}
		}
	}
	got := a.db.RepairSet(peer, time.Now())
	if len(got) != 1 {
		t.Fatalf("want one repair for the single lagging origin, got %d: %+v", len(got), got)
	}
	if got[0].Advertisement.Version.Sequence != mark.Version.Sequence {
		t.Fatalf("repair version %+v does not match current watermark %+v", got[0].Advertisement.Version, mark.Version)
	}
	found := false
	for _, l := range got[0].Advertisement.Links {
		if l.Peer == "A" && l.Cost == 42 {
			found = true
		}
	}
	if !found {
		t.Fatalf("repair body does not match the v2 content: %+v", got[0].Advertisement.Links)
	}
}

// repairFrameBytes measures the exact wire size the converge layer would queue
// for an envelope, including the advertisement frame wrapper.
func repairFrameBytes(t *testing.T, ad lsdb.Envelope) int {
	t.Helper()
	body, err := json.Marshal(AdvertisementFrame{Envelope: ad})
	if err != nil {
		t.Fatal(err)
	}
	return len(body)
}

func TestLargePrefixInventoryRepairComparison(t *testing.T) {
	const prefixesPerOrigin = 256
	cfg := neighbor.Config{Version: 1, HelloMS: 20, HoldMS: 200, RefreshMS: 600_000, LifetimeMS: 1_800_000,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B"}, {ID: "C"}, {ID: "D"}},
		Links: []neighbor.Link{
			{A: "A", B: "B", AToB: 4, BToA: 4},
			{A: "A", B: "C", AToB: 4, BToA: 4},
			{A: "A", B: "D", AToB: 4, BToA: 4},
		}}
	for i := range prefixesPerOrigin {
		cfg.Routers[1].Prefixes = append(cfg.Routers[1].Prefixes, neighbor.Prefix{Network: prefix32(i), Cost: 3})
		cfg.Routers[2].Prefixes = append(cfg.Routers[2].Prefixes, neighbor.Prefix{Network: prefix32(i + 300), Cost: 3})
		cfg.Routers[3].Prefixes = append(cfg.Routers[3].Prefixes, neighbor.Prefix{Network: prefix32(i + 600), Cost: 3})
	}
	dir := shortDirectory(t)
	nodes := map[neighbor.RouterID]*Node{}
	for _, id := range []neighbor.RouterID{"A", "B", "C", "D"} {
		nodes[id] = runNode(t, cfg, id, dir, Hooks{})
	}
	eventually(t, func() bool {
		for _, n := range nodes {
			if !n.Status().Settled || len(n.Status().Watermarks) != 4 {
				return false
			}
		}
		return true
	})

	a := nodes["A"]
	now := time.Now()
	watermarks := a.db.Snapshot().Watermarks()

	// Before: a full-difference implementation materializes and copies every
	// live origin regardless of what the peer already holds.
	full := a.db.Advertisements(now)
	fullBytes, fullOrigins := 0, len(full)
	for _, e := range full {
		fullBytes += repairFrameBytes(t, e)
	}

	// After: the same large-prefix inventory where the peer is behind on exactly
	// one origin (D one sequence behind) yields one repair advertisement.
	peer := make([]lsdb.Watermark, len(watermarks))
	copy(peer, watermarks)
	for i, w := range peer {
		if w.Origin == "D" {
			peer[i].Version = lsdb.Version{Incarnation: w.Version.Incarnation, Sequence: w.Version.Sequence - 1}
		}
	}
	repairs := a.db.RepairSet(peer, now)
	repairBytes, repairOrigins := 0, len(repairs)
	for _, e := range repairs {
		repairBytes += repairFrameBytes(t, e)
	}
	t.Logf("same large-prefix inventory: full copy would send %d origins / %d bytes, targeted repair sends %d origins / %d bytes",
		fullOrigins, fullBytes, repairOrigins, repairBytes)
	if repairOrigins != 1 || repairs[0].Advertisement.Origin != "D" {
		t.Fatalf("targeted repair = %+v, want only the one lagging origin D", repairs)
	}
	if repairOrigins >= fullOrigins || repairBytes >= fullBytes {
		t.Fatalf("repair did not reduce copied volume: %d/%d vs full %d/%d",
			repairOrigins, repairBytes, fullOrigins, fullBytes)
	}

	// With every watermark current, no repair advertisement is produced at all.
	if got := a.db.RepairSet(watermarks, now); len(got) != 0 {
		t.Fatalf("current high watermarks produced %d repairs", len(got))
	}
}
