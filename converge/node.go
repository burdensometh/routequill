package converge

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/probe"
	"routequill/route"
	"routequill/spf"
)

type Options struct {
	Config    neighbor.Config
	Router    neighbor.RouterID
	FabricDir string
	StateDir  string
	Clock     neighbor.Clock
	Hooks     Hooks
}

type Node struct {
	id        neighbor.RouterID
	clock     neighbor.Clock
	cfg       neighbor.Config
	hooks     Hooks
	links     *neighbor.Table
	fabric    *neighbor.Fabric
	db        *lsdb.Database
	fib       *fib.Store
	probe     *probe.Engine
	allowed   map[neighbor.RouterID]map[neighbor.RouterID]uint32
	stateDir  string
	fabricDir string
	stateLock *os.File
	wireLock  *os.File

	local        atomic.Pointer[LocalState]
	calculation  atomic.Pointer[Calculation]
	receipt      atomic.Pointer[fib.Receipt]
	schedule     atomic.Pointer[SchedulerView]
	verification atomic.Pointer[probe.CheckResult]
	syncView     atomic.Pointer[OriginsStatus]
	counters     wireCounters

	initializing atomic.Bool
	cancel       context.CancelFunc
	runMu        sync.Mutex
	stopping     bool
	closed       chan struct{}
	actions      chan actionRequest
	network      chan neighbor.Packet
	probes       chan neighbor.Packet
	outgoing     chan outgoing
	work         chan computeResult

	// The event loop exclusively owns the following process state.
	helloSequence  uint64
	originSequence uint64
	dirtyLocal     bool
	lastAdvert     time.Time
	lastInventory  time.Time
	syncCounts     SyncView
	worker         SchedulerView
}

type computeResult struct {
	calculation *Calculation
	revision    lsdb.Revision
	reused      bool
	err         error
}

func Open(o Options) (*Node, error) {
	if err := o.Config.Validate(); err != nil {
		return nil, err
	}
	r, ok := o.Config.Router(o.Router)
	if !ok || o.StateDir == "" || o.FabricDir == "" {
		return nil, fmt.Errorf("configured router, state and fabric are required")
	}
	if o.Clock == nil {
		o.Clock = neighbor.NewClock()
	}
	stateDir, err := filepath.Abs(o.StateDir)
	if err != nil {
		return nil, err
	}
	fabricDir, err := filepath.Abs(o.FabricDir)
	if err != nil {
		return nil, err
	}
	n := &Node{id: o.Router, cfg: o.Config, clock: o.Clock, hooks: o.Hooks, stateDir: stateDir, fabricDir: fabricDir,
		closed: make(chan struct{}), actions: make(chan actionRequest, 64), network: make(chan neighbor.Packet, 128),
		probes: make(chan neighbor.Packet, 128), outgoing: make(chan outgoing, 256), work: make(chan computeResult, 1)}
	if err := n.openResources(r); err != nil {
		n.closeResources()
		return nil, err
	}
	return n, nil
}

func (n *Node) openResources(r neighbor.Router) error {
	var err error
	n.stateLock, err = claim(n.stateDir, ".lock")
	if err != nil {
		return err
	}
	n.wireLock, err = fabricLock(n.fabricDir, n.id)
	if err != nil {
		return err
	}
	n.allowed = make(map[neighbor.RouterID]map[neighbor.RouterID]uint32)
	for _, r := range n.cfg.Routers {
		n.allowed[r.ID] = n.cfg.Adjacent(r.ID)
	}
	n.db, err = lsdb.Open(n.stateDir, n.hooks.Journal)
	if err != nil {
		return err
	}
	store, rec, err := fib.Open(n.stateDir, n.id, n.hooks.FIB)
	if err != nil {
		return err
	}
	n.fib = store
	if rec.Recovered {
		if rec.Source.View > n.db.Snapshot().Revision().View {
			return fmt.Errorf("installed FIB points beyond committed journal")
		}
		n.receipt.Store(&rec)
	}
	local, err := initializeLocal(n.stateDir, r, n.allowed[n.id], n.db)
	if err != nil {
		return err
	}
	n.local.Store(local)
	n.links = neighbor.New(n.allowed[n.id], n.cfg.HoldFor())
	for _, l := range local.Links {
		n.links.SetCost(l.Peer, l.Cost)
		n.links.SetEnabled(l.Peer, l.Enabled)
	}

	if err := neighbor.RemoveStaleSocket(neighbor.Address(n.fabricDir, n.id, "wire")); err != nil {
		return err
	}
	n.fabric, err = neighbor.OpenFabric(n.fabricDir, n.id, n.cfg.Routers)
	if err != nil {
		return err
	}
	n.probe, err = probe.New(probe.Options{Router: n.id, FIB: n.fib, Links: n.links, Sender: n.fabric,
		Local: func(a netip.Addr) bool { return n.local.Load().contains(a) }, BeforeSend: n.hooks.BeforeProbeSend})
	return err
}

func (n *Node) closeResources() {
	if n.fabric != nil {
		n.fabric.Close()
	}
	if n.db != nil {
		n.db.Close()
	}
	if n.wireLock != nil {
		n.wireLock.Close()
	}
	if n.stateLock != nil {
		n.stateLock.Close()
	}
}

func (n *Node) ControlPath() string { return neighbor.Address(n.fabricDir, n.id, "ctl") }

func (n *Node) Close() {
	n.runMu.Lock()
	switch {
	case n.cancel != nil:
		n.cancel()
	case !n.stopping:
		n.stopping = true
		n.closeResources()
		close(n.closed)
	}
	n.runMu.Unlock()
	<-n.closed
}

func (n *Node) Run(parent context.Context) error {
	n.runMu.Lock()
	if n.cancel != nil || n.stopping {
		n.runMu.Unlock()
		return fmt.Errorf("router process has already run or closed")
	}
	ctx, cancel := context.WithCancel(parent)
	n.cancel = cancel
	n.runMu.Unlock()
	var peers sync.WaitGroup
	defer func() {
		cancel()
		n.fabric.Close()
		peers.Wait()
		n.closeResources()
		close(n.closed)
	}()
	if _, err := n.db.Expire(n.clock.Now()); err != nil {
		return err
	}
	n.dirtyLocal = true
	if _, err := n.publishOrigin(n.clock.Now()); err != nil {
		return err
	}
	n.initializing.Store(true)

	wireErr := make(chan error, 1)
	peers.Add(1)
	go func() {
		defer peers.Done()
		wireErr <- n.fabric.Receive(n.inbound)
	}()
	for range 4 {
		peers.Add(1)
		go func() { defer peers.Done(); n.probeWorker(ctx) }()
	}
	peers.Add(1)
	go func() { defer peers.Done(); n.outbound(ctx) }()

	tick := time.NewTicker(n.cfg.HelloEvery())
	defer tick.Stop()
	n.sendHellos()
	n.copySync()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-wireErr:
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return fmt.Errorf("receive fabric: %w", err)
			}
			return errors.New("fabric closed during operation")
		case <-tick.C:
			n.cycle(n.clock.Now(), ctx, &peers)
		case packet := <-n.network:
			if err := n.OnEvent(packet, n.clock.Now()); err != nil {
				n.counters.inputErrors.Add(1)
				n.noteError(err)
			}
		case change := <-n.actions:
			if err := change.ctx.Err(); err != nil {
				change.result <- actionResult{err: err}
				continue
			}
			rec, err := n.mutate(change.change, n.clock.Now())
			change.result <- actionResult{receipt: rec, err: err}
		case result := <-n.work:
			n.install(result)
		}
	}
}

func (n *Node) cycle(now time.Time, ctx context.Context, live *sync.WaitGroup) {
	n.sendHellos()
	for _, change := range n.links.AdvanceTime(now) {
		n.dirtyLocal = n.dirtyLocal || change.GraphChanged()
	}
	if n.dirtyLocal || now.Sub(n.lastAdvert) >= n.cfg.RefreshEvery() {
		if _, err := n.publishOrigin(now); err != nil {
			n.noteError(err)
		}
	}
	if rec, err := n.db.Expire(now); err != nil {
		n.noteError(err)
	} else {
		if rec.Disposition != "" {
			n.count(rec.Disposition)
		}
		if rec.Warning != "" {
			n.noteError(errors.New(rec.Warning))
		}
	}
	if now.Sub(n.lastInventory) >= n.cfg.RefreshEvery()/2 {
		n.syncAll()
		n.lastInventory = now
	}
	n.copySync()
	n.scheduleWork(ctx, live)
}

func (n *Node) scheduleWork(ctx context.Context, live *sync.WaitGroup) {
	g := n.db.Snapshot()
	rev := g.Revision()
	n.worker.Requested = rev
	defer n.publishSchedule()
	if n.worker.Working || (n.calculation.Load() != nil && n.fib.Snapshot().Source() == rev) {
		return
	}
	n.worker.Working = true
	n.worker.Runs++
	live.Add(1)
	go func() {
		defer live.Done()
		result := computeResult{revision: rev}
		result.calculation, result.reused, result.err = n.calculate(g)
		select {
		case n.work <- result:
		case <-ctx.Done():
		}
	}()
}

// calculate runs off the event loop goroutine, so it must not touch the
// event-loop-owned worker state. It reports whether the result reused a prior
// shortest-path tree instead of running a fresh SPF.
func (n *Node) calculate(g *lsdb.GraphView) (*Calculation, bool, error) {
	if hook := n.hooks.BeforeCalculate; hook != nil {
		if err := hook(g.Revision()); err != nil {
			return nil, false, err
		}
	}
	previous := n.calculation.Load()
	if previous != nil && previous.Graph.Revision().GraphHash == g.Revision().GraphHash {
		// Prefix-only revision: the directed edges and their costs are
		// identical, so the old shortest-path tree still proves every least-cost
		// walk and equal-cost first hop. Reselect only the touched prefixes.
		if paths, ok := spf.Reuse(previous.Paths, g); ok {
			diff := lsdb.DiffPrefixes(previous.Graph, g)
			desired, err := route.SelectIncremental(g, paths, previous.Desired, diff)
			if err == nil {
				return &Calculation{Graph: g, Paths: paths, Desired: desired}, true, nil
			}
			// A reuse mismatch is a programming error, not a data condition;
			// fall through to a cold calculation to stay correct.
		}
	}
	p, err := spf.Calculate(g, n.id)
	if err != nil {
		return nil, false, err
	}
	desired, err := route.Select(g, p)
	if err != nil {
		return nil, false, err
	}
	return &Calculation{Graph: g, Paths: p, Desired: desired}, false, nil
}

func (n *Node) Reconcile(c *Calculation) (fib.Receipt, error) {
	p, err := n.fib.BuildPlan(c.Desired, c.Graph)
	if err != nil {
		return fib.Receipt{}, err
	}
	return n.fib.Commit(p)
}

func (n *Node) install(result computeResult) {
	n.worker.Working = false
	defer n.publishSchedule()
	current := n.db.Snapshot().Revision()
	n.worker.Requested = current
	if current != result.revision {
		n.worker.Superseded++
		return
	}
	if result.reused {
		n.worker.SPFReused++
	}
	if result.err != nil {
		n.worker.LastError = result.err.Error()
		return
	}
	n.calculation.Store(result.calculation)
	receipt, err := n.Reconcile(result.calculation)
	if err != nil {
		n.worker.LastError = err.Error()
		return
	}
	n.receipt.Store(&receipt)
	n.worker.Completed = result.revision
	n.worker.LastError = receipt.Warning
}

func (n *Node) publishSchedule() {
	value := n.worker
	n.schedule.Store(&value)
}

func (n *Node) noteError(err error) {
	n.worker.LastError = err.Error()
	n.publishSchedule()
}
