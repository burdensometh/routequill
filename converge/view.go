package converge

import (
	"context"
	"fmt"
	"net/netip"
	"sync/atomic"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/probe"
	"routequill/route"
	"routequill/spf"
)

type Calculation struct {
	Graph   *lsdb.GraphView
	Paths   *spf.Paths
	Desired *route.Desired
}

type Hooks struct {
	Journal         lsdb.JournalHooks
	FIB             fib.Hooks
	BeforeCalculate func(lsdb.Revision) error
	BeforeProbeSend func(probe.Hop) error
}

type SchedulerView struct {
	Requested  lsdb.Revision `json:"requested"`
	Working    bool          `json:"working"`
	Completed  lsdb.Revision `json:"completed"`
	Runs       uint64        `json:"spf_runs"`
	Superseded uint64        `json:"superseded"`
	LastError  string        `json:"last_error,omitempty"`
}

type WireView struct {
	Received    uint64 `json:"received"`
	Sent        uint64 `json:"sent"`
	Dropped     uint64 `json:"dropped"`
	SendErrors  uint64 `json:"send_errors"`
	InputErrors uint64 `json:"input_errors"`
}

type wireCounters struct {
	received    atomic.Uint64
	sent        atomic.Uint64
	dropped     atomic.Uint64
	sendErrors  atomic.Uint64
	inputErrors atomic.Uint64
}

func (c *wireCounters) view() WireView {
	return WireView{Received: c.received.Load(), Sent: c.sent.Load(), Dropped: c.dropped.Load(),
		SendErrors: c.sendErrors.Load(), InputErrors: c.inputErrors.Load()}
}

type RetentionView struct {
	PeriodMS int64               `json:"period_ms"`
	Active   []neighbor.RouterID `json:"active,omitempty"`
	Entries  uint64              `json:"entries"`
	Renewed  uint64              `json:"renewed"`
	Expired  uint64              `json:"expired"`
	Broken   uint64              `json:"broken"`
}

type Status struct {
	Router           neighbor.RouterID  `json:"router"`
	Incarnation      uint64             `json:"incarnation"`
	Neighbors        []neighbor.Session `json:"neighbors"`
	Source           lsdb.Revision      `json:"source_revision"`
	Watermarks       []lsdb.Watermark   `json:"watermarks"`
	Installed        fib.Receipt        `json:"installed"`
	InstalledRoutes  int                `json:"installed_routes"`
	Settled          bool               `json:"settled"`
	Scheduler        SchedulerView      `json:"scheduler"`
	Wire             WireView           `json:"wire"`
	Retention        RetentionView      `json:"retention"`
	LastVerification *probe.CheckResult `json:"last_verification,omitempty"`
}

func (n *Node) Status() Status {
	g := n.db.Snapshot()
	installed := n.fib.Snapshot()
	last := n.receipt.Load()
	rec := fib.Receipt{Generation: installed.Generation(), Source: installed.Source(), Digest: installed.Digest()}
	if last != nil && last.Generation == rec.Generation && last.Digest == rec.Digest {
		rec = *last
	}
	s := SchedulerView{}
	if schedule := n.schedule.Load(); schedule != nil {
		s = *schedule
	}
	neighbors := n.links.Sessions()
	active := make([]neighbor.RouterID, 0, len(neighbors))
	for _, link := range neighbors {
		if link.InRetention() {
			active = append(active, link.Peer)
		}
	}
	return Status{
		Router: n.id, Incarnation: n.local.Load().Incarnation, Neighbors: neighbors,
		Source: g.Revision(), Watermarks: g.Watermarks(), Installed: rec, InstalledRoutes: installed.Count(),
		Settled: rec.Generation > 0 && rec.Source == g.Revision(), Scheduler: s, Wire: n.counters.view(),
		Retention: RetentionView{PeriodMS: n.links.Retention().Milliseconds(), Active: active,
			Entries: n.retention.entries.Load(), Renewed: n.retention.renewed.Load(),
			Expired: n.retention.expired.Load(), Broken: n.retention.broken.Load()},
		LastVerification: n.verification.Load(),
	}
}

func (n *Node) Graph() *lsdb.GraphView { return n.db.Snapshot() }

func (n *Node) Installed() fib.ImageV1 { return n.fib.Snapshot().Image() }

func (n *Node) ExplainPath(id neighbor.RouterID) (spf.Path, lsdb.Revision, error) {
	p := n.calculation.Load()
	if p == nil {
		return spf.Path{}, lsdb.Revision{}, fmt.Errorf("no SPF result yet")
	}
	return p.Paths.ExplainPath(id), p.Graph.Revision(), nil
}

func (n *Node) ExplainProof(id neighbor.RouterID) (spf.Proof, lsdb.Revision, error) {
	p := n.calculation.Load()
	if p == nil {
		return spf.Proof{}, lsdb.Revision{}, fmt.Errorf("no SPF result yet")
	}
	proof, err := p.Paths.ExplainProof(p.Graph, id)
	return proof, p.Graph.Revision(), err
}

func (n *Node) Lookup(flow fib.Flow) (fib.Decision, error) {
	return n.fib.Lookup(flow)
}

func (n *Node) ExplainPrefix(prefix netip.Prefix) (route.Choice, lsdb.Revision, error) {
	p := n.calculation.Load()
	if p == nil {
		return route.Choice{}, lsdb.Revision{}, fmt.Errorf("no prefix result yet")
	}
	ch, ok := p.Desired.ExplainPrefix(prefix)
	if !ok {
		return route.Choice{}, p.Graph.Revision(), fmt.Errorf("prefix %s not advertised in computed view", prefix)
	}
	return ch, p.Graph.Revision(), nil
}

func (n *Node) Probe(ctx context.Context, f fib.Flow, limit int, data []byte) (probe.Trace, error) {
	return n.probe.Send(ctx, f, limit, data)
}

func (n *Node) Verify(ctx context.Context, request probe.CheckRequest) (probe.CheckResult, error) {
	rec, err := n.probe.Check(ctx, request)
	if err == nil {
		n.verification.Store(&rec)
	}
	return rec, err
}
