package converge

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/probe"
)

func shortDirectory(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "rq-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func runNode(t *testing.T, config neighbor.Config, root neighbor.RouterID, base string, hooks Hooks) *Node {
	t.Helper()
	n, err := Open(Options{Config: config, Router: root, FabricDir: filepath.Join(base, "wire"),
		StateDir: filepath.Join(base, string(root)), Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan error, 1)
	go func() { stop <- n.Run(context.Background()) }()
	key := nodeKey{base: base, id: root}
	if previous, ok := runningNodes[key]; ok {
		previous.Close()
	}
	runningNodes[key] = n
	t.Cleanup(func() {
		n.Close()
		if err := <-stop; err != nil {
			t.Errorf("run %s: %v", root, err)
		}
		delete(runningNodes, key)
	})
	return n
}

// restartNode stops the node owning the durable state directory and starts a
// fresh process on the same directories, exactly like an operator restart.
func restartNode(t *testing.T, config neighbor.Config, base string, root neighbor.RouterID) *Node {
	t.Helper()
	key := nodeKey{base: base, id: root}
	previous, ok := runningNodes[key]
	if !ok {
		t.Fatalf("node %s is not running", root)
	}
	previous.Close()
	delete(runningNodes, key)
	return runNode(t, config, root, base, Hooks{})
}

func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	until := time.NewTimer(6 * time.Second)
	defer until.Stop()
	poll := time.NewTicker(15 * time.Millisecond)
	defer poll.Stop()
	for !fn() {
		select {
		case <-until.C:
			t.Fatal("condition did not converge")
		case <-poll.C:
		}
	}
}

func TestActualForwardThenWithdraw(t *testing.T) {
	p := netip.MustParsePrefix("198.51.100.0/24")
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B", Prefixes: []neighbor.Prefix{{Network: p}}}},
		Links:   []neighbor.Link{{A: "A", B: "B", AToB: 5, BToA: 20}}}
	dir := shortDirectory(t)
	var drop atomic.Bool
	a := runNode(t, cfg, "A", dir, Hooks{
		BeforeProbeSend: func(h probe.Hop) error {
			if drop.Load() {
				return fmt.Errorf("controlled link interruption")
			}
			return nil
		},
	})
	b := runNode(t, cfg, "B", dir, Hooks{})
	flow := fib.Flow{Source: netip.MustParseAddr("192.0.2.7"), Destination: p.Addr().Next(), Protocol: 17}
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return got.Found && got.NextHop == "B" && b.Status().InstalledRoutes == 1
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	limited, err := a.Probe(ctx, flow, 1, []byte("one hop"))
	if err != nil || limited.Result != probe.HopsExceeded || limited.At != "A" {
		t.Fatalf("hop bound: %+v %v", limited, err)
	}
	full, err := a.Probe(ctx, flow, 4, []byte("actual datagram"))
	if err != nil || full.Result != probe.Delivered || full.At != "B" || len(full.Hops) != 2 ||
		full.Hops[0].Decision.Generation == 0 || !full.Hops[1].Decision.Local {
		t.Fatalf("forwarded data: %+v %v", full, err)
	}
	drop.Store(true)
	stopped, err := a.Probe(ctx, flow, 4, []byte("pause at fabric"))
	if err != nil || stopped.Result != probe.LinkDown || stopped.At != "A" || len(stopped.Hops) != 1 ||
		stopped.Hops[0].Decision.Generation != full.Hops[0].Decision.Generation {
		t.Fatalf("link interruption changed installed route or bypassed the boundary: %+v %v", stopped, err)
	}
	drop.Store(false)
	if _, err := b.Change(ctx, LocalChange{Action: "withdraw", Network: p}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		got, _ := a.Lookup(flow)
		return !got.Found
	})
	missing, err := a.Probe(ctx, flow, 4, nil)
	if err != nil || missing.Result != probe.NoRoute || missing.At != "A" {
		t.Fatalf("withdrawn: %+v %v", missing, err)
	}
}

func TestOlderCalculationCannotInstallAfterNewInput(t *testing.T) {
	cfg := neighbor.Config{Version: 1, HelloMS: 20, HoldMS: 100, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{{ID: "A"}}}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	n := runNode(t, cfg, "A", shortDirectory(t), Hooks{
		BeforeCalculate: func(rev lsdb.Revision) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return nil
		},
	})
	var unlocked atomic.Bool
	unblock := func() {
		if unlocked.CompareAndSwap(false, true) {
			close(release)
		}
	}
	defer unblock()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("calculation did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p := netip.MustParsePrefix("203.0.113.0/24")
	rec, err := n.Change(ctx, LocalChange{Action: "announce", Network: p, Cost: 3})
	if err != nil || !rec.Advertised {
		t.Fatalf("new input %+v %v", rec, err)
	}
	if n.Status().Installed.Generation != 0 {
		t.Fatal("blocked work became visible")
	}
	unblock()
	eventually(t, func() bool {
		state := n.Status()
		return state.Settled && state.InstalledRoutes == 1
	})
	if state := n.Status(); state.Scheduler.Superseded == 0 || state.Installed.Generation != 1 ||
		state.Installed.Source != rec.Revision {
		t.Fatalf("obsolete work advanced installation: %+v", state)
	}
}

func TestProcessClaimsDoNotOverwriteOtherNode(t *testing.T) {
	base := shortDirectory(t)
	cfg := neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 300, LifetimeMS: 900,
		Routers: []neighbor.Router{{ID: "A"}, {ID: "B"}}}
	n, err := Open(Options{Config: cfg, Router: "A", FabricDir: base, StateDir: filepath.Join(base, "state")})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	for _, o := range []Options{
		{Config: cfg, Router: "A", FabricDir: base, StateDir: filepath.Join(base, "other-state")},
		{Config: cfg, Router: "B", FabricDir: base, StateDir: filepath.Join(base, "state")},
	} {
		if conflict, err := Open(o); err == nil {
			conflict.Close()
			t.Fatal(fmt.Sprintf("claim was not exclusive for %s", o.Router))
		}
	}
	if _, err := os.Stat(neighbor.Address(base, "A", "wire")); err != nil {
		t.Fatal(err)
	}
}
