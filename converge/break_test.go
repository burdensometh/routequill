package converge

import (
	"encoding/json"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

func openStatic(t *testing.T, cfg neighbor.Config, id neighbor.RouterID) *Node {
	t.Helper()
	dir := shortDirectory(t)
	n, err := Open(Options{Config: cfg, Router: id, FabricDir: dir + "/wire", StateDir: dir + "/state"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	return n
}

// retainBOnA builds a node A with B and C established, then ages B into
// retention at the returned base clock.
func retainBOnA(t *testing.T) (*Node, time.Time) {
	t.Helper()
	a := openStatic(t, retentionConfig(60_000), "A")
	base := time.Unix(1000, 0)
	for _, peer := range []neighbor.RouterID{"B", "C"} {
		if _, err := a.links.ReceiveHello(peer, neighbor.Hello{Router: peer, Incarnation: 1, Sequence: 1}, base); err != nil {
			t.Fatal(err)
		}
	}
	a.links.AdvanceTime(base.Add(200 * time.Millisecond))
	if s, _ := a.links.Session("B"); !s.InRetention() {
		t.Fatalf("B not retained: %+v", s)
	}
	return a, base
}

func deliverAd(t *testing.T, a *Node, base time.Time, at time.Duration, ad lsdb.Advertisement) {
	t.Helper()
	body, err := json.Marshal(AdvertisementFrame{Scope: Scope{Boot: 1, Greeting: 1},
		Envelope: lsdb.Envelope{Advertisement: ad}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.OnEvent(neighbor.Packet{From: "C", Kind: neighbor.LinkState, Body: body}, base.Add(at)); err != nil {
		t.Fatal(err)
	}
}

// TestSameIncarnationOmissionEndsRetention: the peer at the incarnation we
// retained withdraws the adjacency explicitly, so retained service must stop at
// once rather than waiting out the window.
func TestSameIncarnationOmissionEndsRetention(t *testing.T) {
	a, base := retainBOnA(t)
	deliverAd(t, a, base, 250*time.Millisecond, lsdb.Advertisement{Origin: "B",
		Version: lsdb.Version{Incarnation: 1, Sequence: 2}, ValidForMS: 30_000,
		Links: []lsdb.Adjacency{{Peer: "A", Cost: 10}}})
	if s, _ := a.links.Session("B"); !s.InRetention() {
		t.Fatalf("claimed link ended retention: %+v", s)
	}
	deliverAd(t, a, base, 300*time.Millisecond, lsdb.Advertisement{Origin: "B",
		Version: lsdb.Version{Incarnation: 1, Sequence: 3}, ValidForMS: 30_000})
	if s, _ := a.links.Session("B"); s.InRetention() || s.Up {
		t.Fatalf("explicit break did not end retention: %+v", s)
	}
}

// TestRestartedPeerOmissionKeepsRetention: a fresh incarnation whose first
// advertisement has not yet rebuilt its links is a reconnect in progress, not
// an explicit break, so retained service must survive it.
func TestRestartedPeerOmissionKeepsRetention(t *testing.T) {
	a, base := retainBOnA(t)
	deliverAd(t, a, base, 300*time.Millisecond, lsdb.Advertisement{Origin: "B",
		Version: lsdb.Version{Incarnation: 2, Sequence: 1}, ValidForMS: 30_000})
	if s, _ := a.links.Session("B"); !s.InRetention() {
		t.Fatalf("restart omission ended retention: %+v", s)
	}
}
