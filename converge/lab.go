package converge

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"routequill/fib"
	"routequill/neighbor"
	"routequill/probe"
)

type Lab struct {
	ids      []neighbor.RouterID
	clients  map[neighbor.RouterID]Client
	adjacent map[neighbor.RouterID]map[neighbor.LinkKey]uint32
}

type Observation struct {
	Router neighbor.RouterID `json:"router"`
	Status Status            `json:"status"`
	Error  string            `json:"error,omitempty"`
}

type LabStatus struct {
	Settled    bool          `json:"settled"`
	GraphHash  string        `json:"graph_hash,omitempty"`
	PrefixHash string        `json:"prefix_hash,omitempty"`
	Routers    []Observation `json:"routers"`
}

func NewLab(cfg neighbor.Config, dir string) (*Lab, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	l := &Lab{
		clients:  make(map[neighbor.RouterID]Client),
		adjacent: make(map[neighbor.RouterID]map[neighbor.LinkKey]uint32),
	}
	for _, r := range cfg.Routers {
		path, err := ControlSocket(dir, r.ID)
		if err != nil {
			return nil, err
		}
		l.ids = append(l.ids, r.ID)
		l.clients[r.ID] = NewClient(path)
		l.adjacent[r.ID] = cfg.Adjacent(r.ID)
	}
	slices.Sort(l.ids)
	return l, nil
}

func parallel(ctx context.Context, count int, f func(int)) {
	tasks := make(chan int)
	var work sync.WaitGroup
	for range min(count, 8) {
		work.Add(1)
		go func() {
			defer work.Done()
			for idx := range tasks {
				if ctx.Err() == nil {
					f(idx)
				}
			}
		}()
	}
	for i := 0; i < count; i++ {
		select {
		case tasks <- i:
		case <-ctx.Done():
			close(tasks)
			work.Wait()
			return
		}
	}
	close(tasks)
	work.Wait()
}

func (l *Lab) Snapshot(ctx context.Context) LabStatus {
	report := LabStatus{Routers: make([]Observation, len(l.ids))}
	for i, id := range l.ids {
		report.Routers[i].Router = id
	}
	parallel(ctx, len(l.ids), func(i int) {
		row := &report.Routers[i]
		if err := l.clients[row.Router].Get(ctx, "/v1/status", &row.Status); err != nil {
			row.Error = err.Error()
		}
	})
	report.Settled = true
	for i, row := range report.Routers {
		if !l.complete(row) {
			report.Settled = false
		}
		source := row.Status.Source
		if i == 0 {
			report.GraphHash, report.PrefixHash = source.GraphHash, source.PrefixHash
		}
		if source.GraphHash != report.GraphHash || source.PrefixHash != report.PrefixHash {
			report.Settled = false
		}
	}
	return report
}

func (l *Lab) complete(row Observation) bool {
	if row.Error != "" || !row.Status.Settled || row.Router != row.Status.Router {
		return false
	}
	if len(row.Status.Watermarks) != len(l.ids) {
		return false
	}
	for i, source := range row.Status.Watermarks {
		if source.Origin != l.ids[i] || !source.Live {
			return false
		}
	}
	return true
}

// Await requires consecutive complete observations of the same topology.
// Refresh messages may advance metadata while topology and reachability stay fixed.
func (l *Lab) Await(ctx context.Context, poll time.Duration, rounds int) (LabStatus, error) {
	if poll < 10*time.Millisecond || rounds < 1 || rounds > 20 {
		return LabStatus{}, fmt.Errorf("invalid convergence observation window")
	}
	tick := time.NewTicker(poll)
	defer tick.Stop()
	var graph, prefix string
	var last LabStatus
	seen := 0
	for {
		last = l.Snapshot(ctx)
		if last.Settled {
			if last.GraphHash == graph && last.PrefixHash == prefix {
				seen++
			} else {
				seen = 1
			}
			graph, prefix = last.GraphHash, last.PrefixHash
			if seen >= rounds {
				return last, nil
			}
		} else {
			seen = 0
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return last, fmt.Errorf("topology did not settle for %d observations: %w", rounds, ctx.Err())
		}
	}
}

type LabCase struct {
	Version int        `json:"version"`
	Probes  []LabProbe `json:"probes"`
}

type LabProbe struct {
	Name      string            `json:"name"`
	Start     neighbor.RouterID `json:"start"`
	Flow      fib.Flow          `json:"flow"`
	Limit     int               `json:"limit"`
	Outcome   probe.Outcome     `json:"outcome"`
	Terminal  neighbor.RouterID `json:"terminal,omitempty"`
	FirstHop  neighbor.RouterID `json:"first_hop,omitempty"`
	FirstLink neighbor.LinkID   `json:"first_link,omitempty"`
}

type LabResult struct {
	Before  LabStatus        `json:"before"`
	After   LabStatus        `json:"after"`
	Stable  bool             `json:"stable_topology"`
	Passed  bool             `json:"passed"`
	Results []LabProbeResult `json:"results"`
}

type LabProbeResult struct {
	Name   string      `json:"name"`
	Passed bool        `json:"passed"`
	Trace  probe.Trace `json:"trace"`
	Issue  string      `json:"issue,omitempty"`
}

func (l *Lab) Check(ctx context.Context, test LabCase) (LabResult, error) {
	if err := l.validateCase(test); err != nil {
		return LabResult{}, err
	}
	report := LabResult{Before: l.Snapshot(ctx), Results: make([]LabProbeResult, len(test.Probes))}
	for i, req := range test.Probes {
		report.Results[i].Name = req.Name
	}
	if !report.Before.Settled {
		return report, fmt.Errorf("cannot check probes before topology is settled")
	}
	parallel(ctx, len(test.Probes), func(i int) {
		req := test.Probes[i]
		row := &report.Results[i]
		payload := []byte("routequill-lab:" + req.Name)
		request := ProbeInput{Flow: req.Flow, Limit: req.Limit, Payload: payload}
		if err := l.clients[req.Start].Post(ctx, "/v1/probe", request, &row.Trace); err != nil {
			row.Issue = err.Error()
			return
		}
		row.Issue = probeIssue(req, row.Trace)
		row.Passed = row.Issue == ""
	})
	report.After = l.Snapshot(ctx)
	report.Stable = report.After.Settled && report.Before.GraphHash == report.After.GraphHash &&
		report.Before.PrefixHash == report.After.PrefixHash
	report.Passed = report.Stable
	for _, row := range report.Results {
		report.Passed = report.Passed && row.Passed
	}
	if ctx.Err() != nil {
		return report, ctx.Err()
	}
	return report, nil
}

func (l *Lab) validateCase(test LabCase) error {
	if test.Version != 1 || len(test.Probes) == 0 || len(test.Probes) > 128 {
		return fmt.Errorf("invalid v1 lab case")
	}
	names := make(map[string]bool)
	for _, p := range test.Probes {
		if p.Name == "" || len(p.Name) > 80 || names[p.Name] || p.Limit < 1 || p.Limit > probe.MaxHops {
			return fmt.Errorf("invalid lab probe name or limit: %q", p.Name)
		}
		names[p.Name] = true
		if _, err := p.Flow.Normalize(); err != nil {
			return fmt.Errorf("lab probe %s: %w", p.Name, err)
		}
		for i, id := range []neighbor.RouterID{p.Start, p.Terminal, p.FirstHop} {
			if id == "" && i != 0 {
				continue
			}
			if _, ok := l.clients[id]; !ok {
				return fmt.Errorf("lab probe %s names unknown router %s", p.Name, id)
			}
		}
		switch p.Outcome {
		case probe.Delivered, probe.NoEndpoint, probe.NoRoute, probe.HopsExceeded, probe.LinkDown:
		default:
			return fmt.Errorf("lab probe %s has invalid outcome", p.Name)
		}
	}
	return nil
}

func probeIssue(expected LabProbe, t probe.Trace) string {
	switch {
	case t.Result != expected.Outcome:
		return fmt.Sprintf("outcome %s instead of %s", t.Result, expected.Outcome)
	case expected.Terminal != "" && t.At != expected.Terminal:
		return fmt.Sprintf("termination at %s instead of %s", t.At, expected.Terminal)
	case expected.FirstHop != "" && (len(t.Hops) == 0 || t.Hops[0].Decision.NextHop != expected.FirstHop):
		return fmt.Sprintf("first hop differs from %s", expected.FirstHop)
	case expected.FirstLink != "" && len(t.Hops) > 0 && t.Hops[0].Decision.NextLink != expected.FirstLink:
		return fmt.Sprintf("first link differs from %s", expected.FirstLink)
	default:
		return ""
	}
}
