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
	t.Cleanup(func() {
		n.Close()
		if err := <-stop; err != nil {
			t.Errorf("run %s: %v", root, err)
		}
	})
	return n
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

func terminationConfig() neighbor.Config {
	return neighbor.Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 15_000, LifetimeMS: 45_000,
		Routers: []neighbor.Router{
			{ID: "A"},
			{ID: "B", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.0.0/16")}}},
			{ID: "D", Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}}},
		},
		Links: []neighbor.Link{{A: "A", B: "B", AToB: 5, BToA: 5}, {A: "A", B: "D", AToB: 5, BToA: 5}}}
}

func terminationFlows() (inside, outside fib.Flow) {
	inside = fib.Flow{Source: netip.MustParseAddr("192.0.2.7"), Destination: netip.MustParseAddr("198.51.100.7"), Protocol: 17}
	outside = fib.Flow{Source: netip.MustParseAddr("192.0.2.7"), Destination: netip.MustParseAddr("198.51.7.7"), Protocol: 17}
	return inside, outside
}

func TestExplicitTerminationOverridesRemoteCandidate(t *testing.T) {
	p24 := netip.MustParsePrefix("198.51.100.0/24")
	p16 := netip.MustParsePrefix("198.51.0.0/16")
	cfg := terminationConfig()
	dir := shortDirectory(t)
	a := runNode(t, cfg, "A", dir, Hooks{})
	b := runNode(t, cfg, "B", dir, Hooks{})
	d := runNode(t, cfg, "D", dir, Hooks{})
	inside, outside := terminationFlows()
	change := func(c LocalChange) ActionReceipt {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		rec, err := a.Change(ctx, c)
		if err != nil {
			t.Fatalf("change %+v: %v", c, err)
		}
		return rec
	}
	probeFlow := func(f fib.Flow) probe.Trace {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		trace, err := a.Probe(ctx, f, 8, []byte("routequill-terminate-test"))
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		return trace
	}
	eventually(t, func() bool {
		in, _ := a.Lookup(inside)
		out, _ := a.Lookup(outside)
		return in.Found && in.Prefix == p24 && in.NextHop == "D" && !in.Terminate &&
			out.Found && out.Prefix == p16 && out.NextHop == "B"
	})
	if rec := change(LocalChange{Action: "terminate", Network: p24}); !rec.Changed || !rec.Advertised {
		t.Fatalf("terminate not installed: %+v", rec)
	}
	eventually(t, func() bool {
		got, _ := a.Lookup(inside)
		return got.Found && got.Terminate && got.Prefix == p24 && got.NextHop == ""
	})
	if stopped := probeFlow(inside); stopped.Result != probe.Terminated || stopped.At != "A" ||
		len(stopped.Hops) != 1 || !stopped.Hops[0].Decision.Terminate || stopped.Detail == "" {
		t.Fatalf("terminated probe: %+v", stopped)
	}
	if forwarded := probeFlow(outside); forwarded.Result != probe.Delivered || forwarded.At != "B" ||
		forwarded.Hops[len(forwarded.Hops)-1].Decision.Prefix != p16 {
		t.Fatalf("outside /24 must follow the /16: %+v", forwarded)
	}
	change(LocalChange{Action: "unterminate", Network: p24})
	eventually(t, func() bool {
		got, _ := a.Lookup(inside)
		return got.Found && !got.Terminate && got.Prefix == p24 && got.NextHop == "D"
	})
	if restored := probeFlow(inside); restored.Result != probe.Delivered || restored.At != "D" {
		t.Fatalf("normal /24 not restored: %+v", restored)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := d.Change(ctx, LocalChange{Action: "withdraw", Network: p24}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		got, _ := a.Lookup(inside)
		relay, _ := b.Lookup(inside)
		return got.Found && got.Prefix == p16 && got.NextHop == "B" && relay.Found && relay.Local
	})
	if fallback := probeFlow(inside); fallback.Result != probe.Delivered || fallback.At != "B" {
		t.Fatalf("withdrawn /24 must fall through to the /16: %+v", fallback)
	}
}

func TestTerminationSurvivesRestart(t *testing.T) {
	p24 := netip.MustParsePrefix("198.51.100.0/24")
	cfg := terminationConfig()
	dir := shortDirectory(t)
	runNode(t, cfg, "B", dir, Hooks{})
	runNode(t, cfg, "D", dir, Hooks{})
	inside, _ := terminationFlows()
	change := func(n *Node, c LocalChange) {
		t.Helper()
		eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := n.Change(ctx, c)
			return err == nil
		})
	}
	probeFlow := func(n *Node, f fib.Flow) probe.Trace {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		trace, err := n.Probe(ctx, f, 8, []byte("routequill-restart-test"))
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		return trace
	}
	start := func() *Node {
		n, err := Open(Options{Config: cfg, Router: "A", FabricDir: filepath.Join(dir, "wire"),
			StateDir: filepath.Join(dir, "A")})
		if err != nil {
			t.Fatal(err)
		}
		stop := make(chan error, 1)
		go func() { stop <- n.Run(context.Background()) }()
		t.Cleanup(func() {
			n.Close()
			if err := <-stop; err != nil {
				t.Errorf("restart run: %v", err)
			}
		})
		return n
	}
	first := start()
	eventually(t, func() bool {
		got, _ := first.Lookup(inside)
		return got.Found && got.NextHop == "D"
	})
	change(first, LocalChange{Action: "terminate", Network: p24})
	eventually(t, func() bool {
		got, _ := first.Lookup(inside)
		return got.Found && got.Terminate
	})
	first.Close()
	second := start()
	eventually(t, func() bool {
		got, _ := second.Lookup(inside)
		return got.Found && got.Terminate && got.Prefix == p24
	})
	if stopped := probeFlow(second, inside); stopped.Result != probe.Terminated || stopped.At != "A" {
		t.Fatalf("termination not preserved across restart: %+v", stopped)
	}
	change(second, LocalChange{Action: "unterminate", Network: p24})
	eventually(t, func() bool {
		got, _ := second.Lookup(inside)
		return got.Found && !got.Terminate && got.NextHop == "D"
	})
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
