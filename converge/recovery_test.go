package converge

import (
	"context"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
)

// manualClock reports real elapsed time plus a controllable offset. The node
// ticker drives wall time, so normal events stay ordered; the offset models a
// stopped process by jumping only while the node under test is not running.
type manualClock struct {
	start time.Time
	off   time.Duration
}

func newManualClock() *manualClock { return &manualClock{start: time.Now()} }

func (c *manualClock) Now() time.Time { return c.start.Add(time.Since(c.start)).Add(c.off) }

func (c *manualClock) jump(d time.Duration) { c.off += d }

func recoveryConfig() neighbor.Config {
	return neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 300, LifetimeMS: 1000,
		Routers: []neighbor.Router{
			{ID: "A", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("192.0.2.0/24")}}},
			{ID: "B", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}}},
		},
		Links: []neighbor.Link{{A: "A", B: "B", AToB: 5, BToA: 20}}}
}

func startWithClock(t *testing.T, cfg neighbor.Config, id neighbor.RouterID, base string, clock neighbor.Clock) (*Node, chan error) {
	t.Helper()
	n, err := Open(Options{Config: cfg, Router: id, FabricDir: filepath.Join(base, "wire"),
		StateDir: filepath.Join(base, string(id)), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan error, 1)
	go func() { stop <- n.Run(context.Background()) }()
	return n, stop
}

// stopNode closes a node started with startWithClock. A Run error after a
// clean Close is expected when the process was already shutting down.
func stopNode(t *testing.T, n *Node, stop chan error) {
	t.Helper()
	n.Close()
	<-stop
}

func testFlow() fib.Flow {
	return fib.Flow{Source: netip.MustParseAddr("192.0.2.7"),
		Destination: netip.MustParseAddr("198.51.100.7"), Protocol: 17}
}

func TestNodeReopenSettlesV2LifetimeAndDropsExhaustedRoute(t *testing.T) {
	base := shortDirectory(t)
	cfg := recoveryConfig()
	clockA := newManualClock()
	flow := testFlow()

	b, stopB := startWithClock(t, cfg, "B", base, nil)
	t.Cleanup(func() { stopNode(t, b, stopB) })
	a, stopA := startWithClock(t, cfg, "A", base, clockA)
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "B"
	})
	// Stop only A; its state directory keeps the confirmed v1 journal and FIB.
	stopNode(t, a, stopA)

	// Reopen after the 1s lifetime fully elapsed. B's origin must leave A's
	// graph and forwarding table, while its high watermark is retained.
	clockA.jump(2 * time.Second)
	a, stopA = startWithClock(t, cfg, "A", base, clockA)
	t.Cleanup(func() { stopNode(t, a, stopA) })
	// The exhausted origin leaves the graph and the event loop rebuilds the
	// installed forwarding table without its route.
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return !got.Found
	})
	var retained bool
	for _, w := range a.Graph().Watermarks() {
		if w.Origin == "B" {
			retained = !w.Live
		}
	}
	if !retained {
		t.Fatalf("B high watermark was not retained: %+v", a.Graph().Watermarks())
	}

	view, err := lsdb.InspectRecovery(filepath.Join(base, "A"))
	if err != nil {
		t.Fatal(err)
	}
	if view.Record.Version != 2 || len(view.Record.Entries) == 0 {
		t.Fatalf("recovery header wrong: %+v", view.Record)
	}
	if !view.Record.SettledAt.After(view.Record.Entries[0].ObservedAt) {
		t.Fatalf("settlement did not advance past the last observed event: %+v", view.Record.SettledAt)
	}
	var entry lsdb.LifetimeEntry
	for _, e := range view.Record.Entries {
		if e.Origin == "B" {
			entry = e
		}
	}
	// The two-second jump dominates the much shorter real elapsed test time,
	// so the settled downtime must be at least two seconds.
	if entry.Origin == "" || !entry.Exhausted || entry.RemainingMS != 0 || entry.DowntimeMS < 2000 {
		t.Fatalf("B settlement wrong: %+v", entry)
	}
}

func TestNodeReopenWithoutNewSettlementKeepsDeductionStable(t *testing.T) {
	base := shortDirectory(t)
	cfg := recoveryConfig()
	clockA := newManualClock()
	flow := testFlow()

	b, stopB := startWithClock(t, cfg, "B", base, nil)
	t.Cleanup(func() { stopNode(t, b, stopB) })
	a, stopA := startWithClock(t, cfg, "A", base, clockA)
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found
	})
	stopNode(t, a, stopA)

	// A short downtime leaves B alive but reduces its remaining lifetime.
	clockA.jump(400 * time.Millisecond)
	a, stopA = startWithClock(t, cfg, "A", base, clockA)
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "B"
	})
	first, err := lsdb.InspectRecovery(filepath.Join(base, "A"))
	if err != nil {
		t.Fatal(err)
	}
	stopNode(t, a, stopA)

	// A second reopen reuses the confirmed ledger instead of deducting the
	// already-settled 400ms again.
	clockA.jump(5 * time.Second)
	a, stopA = startWithClock(t, cfg, "A", base, clockA)
	second, err := lsdb.InspectRecovery(filepath.Join(base, "A"))
	if err != nil {
		t.Fatal(err)
	}
	if !first.Record.SettledAt.Equal(second.Record.SettledAt) {
		t.Fatalf("settlement moved on reopen: %v %v", first.Record.SettledAt, second.Record.SettledAt)
	}
	for i := range first.Record.Entries {
		if first.Record.Entries[i] != second.Record.Entries[i] {
			t.Fatalf("entry changed on reopen:\n%+v\n%+v", first.Record.Entries[i], second.Record.Entries[i])
		}
	}
	stopNode(t, a, stopA)
}

func TestV2RecoveryFileLivesBesideImmutableV1Samples(t *testing.T) {
	base := shortDirectory(t)
	cfg := recoveryConfig()
	clockA := newManualClock()
	n, stop := startWithClock(t, cfg, "A", base, clockA)
	eventually(t, func() bool { return n.Status().Installed.Generation > 0 })
	stopNode(t, n, stop)

	clockA.jump(100 * time.Millisecond)
	n2, err := Open(Options{Config: cfg, Router: "A", FabricDir: filepath.Join(base, "wire"),
		StateDir: filepath.Join(base, "A"), Clock: clockA})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { n2.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("reopened node did not close")
	}

	state := filepath.Join(base, "A")
	for _, name := range []string{lsdb.JournalName, lsdb.CheckpointName, fib.ImageName, localFile, lsdb.RecoveryName} {
		if _, err := os.Stat(filepath.Join(state, name)); err != nil {
			t.Fatalf("expected %s beside the v1 files: %v", name, err)
		}
	}
	// The captured v1 sample directory remains readable without any v2 ledger.
	if _, err := InspectState(filepath.Join("..", "examples", "state-v1")); err != nil {
		t.Fatalf("v1 sample must stay readable: %v", err)
	}
}
