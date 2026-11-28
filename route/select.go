package route

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"net/netip"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/spf"
)

type OriginPath struct {
	Origin     neighbor.RouterID   `json:"origin"`
	Distance   uint64              `json:"distance"`
	PrefixCost uint32              `json:"prefix_cost"`
	Total      uint64              `json:"total"`
	FirstHops  []neighbor.RouterID `json:"first_hops,omitempty"`
}

type Candidate struct {
	Prefix    netip.Prefix        `json:"prefix"`
	Local     bool                `json:"local"`
	Terminate bool                `json:"terminate,omitempty"`
	Metric    uint64              `json:"metric"`
	Origins   []neighbor.RouterID `json:"origins"`
	NextHops  []neighbor.RouterID `json:"next_hops,omitempty"`
}

type Choice struct {
	Prefix      netip.Prefix        `json:"prefix"`
	Valid       bool                `json:"valid"`
	Winner      Candidate           `json:"winner"`
	Considered  []OriginPath        `json:"considered"`
	Unreachable []neighbor.RouterID `json:"unreachable"`
}

type Desired struct {
	Router   neighbor.RouterID
	Revision lsdb.Revision
	choices  map[netip.Prefix]Choice
	ordered  []netip.Prefix
}

func Select(g *lsdb.GraphView, p *spf.Paths) (*Desired, error) {
	return SelectWithPolicy(g, p, nil)
}

// SelectWithPolicy overlays explicit local terminations on the announced
// candidates. A termination wins over any candidate for the exact same
// prefix; less specific routes still cover addresses outside it.
func SelectWithPolicy(g *lsdb.GraphView, p *spf.Paths, terminations []netip.Prefix) (*Desired, error) {
	if g == nil || p == nil || g.Revision() != p.Revision() {
		return nil, fmt.Errorf("route selection requires the same graph and SPF view")
	}
	d := &Desired{Router: p.Root(), Revision: g.Revision(), choices: make(map[netip.Prefix]Choice)}
	cache := make(map[neighbor.RouterID]spf.Path)
	g.EachPrefix(func(item lsdb.AnnouncedPrefix) {
		choice := d.choices[item.Network]
		choice.Prefix = item.Network
		hops, ok := cache[item.Origin]
		if !ok {
			hops = p.ExplainPath(item.Origin)
			cache[item.Origin] = hops
		}
		total, ok := spf.AddCost(hops.Distance, item.Cost)
		if !hops.Reachable || !ok {
			choice.Unreachable = append(choice.Unreachable, item.Origin)
		} else {
			choice.Considered = append(choice.Considered, OriginPath{
				Origin: item.Origin, Distance: hops.Distance, PrefixCost: item.Cost, Total: total,
				FirstHops: hops.FirstHops,
			})
		}
		d.choices[item.Network] = choice
	})
	for p, choice := range d.choices {
		choice.Winner, choice.Valid = choose(d.Router, p, choice.Considered)
		d.choices[p] = choice
		d.ordered = append(d.ordered, p)
	}
	for _, t := range terminations {
		if err := (neighbor.Prefix{Network: t}).Validate(); err != nil {
			return nil, fmt.Errorf("invalid local termination: %w", err)
		}
		choice, known := d.choices[t]
		choice.Prefix = t
		choice.Winner = Candidate{Prefix: t, Terminate: true, Origins: []neighbor.RouterID{d.Router}}
		choice.Valid = true
		d.choices[t] = choice
		if !known {
			d.ordered = append(d.ordered, t)
		}
	}
	slices.SortFunc(d.ordered, ComparePrefix)
	return d, nil
}

func choose(root neighbor.RouterID, prefix netip.Prefix, origins []OriginPath) (Candidate, bool) {
	if len(origins) == 0 {
		return Candidate{}, false
	}
	win := Candidate{Prefix: prefix, Metric: ^uint64(0)}
	for _, p := range origins {
		if p.Origin == root {
			return Candidate{Prefix: prefix, Local: true, Metric: p.Total, Origins: []neighbor.RouterID{root}}, true
		}
		if p.Total > win.Metric {
			continue
		}
		if p.Total < win.Metric {
			win.Metric = p.Total
			win.Origins = nil
			win.NextHops = nil
		}
		win.Origins = append(win.Origins, p.Origin)
		win.NextHops = append(win.NextHops, p.FirstHops...)
	}
	slices.Sort(win.Origins)
	win.Origins = slices.Compact(win.Origins)
	slices.Sort(win.NextHops)
	win.NextHops = slices.Compact(win.NextHops)
	orderHops(prefix, win.NextHops)
	return win, len(win.NextHops) > 0
}

func orderHops(prefix netip.Prefix, hops []neighbor.RouterID) {
	if len(hops) < 2 {
		return
	}
	keys := make(map[neighbor.RouterID][32]byte, len(hops))
	for _, h := range hops {
		keys[h] = sha256.Sum256([]byte(prefix.String() + "/" + string(h)))
	}
	slices.SortFunc(hops, func(a, b neighbor.RouterID) int {
		ka, kb := keys[a], keys[b]
		if order := slices.Compare(ka[:], kb[:]); order != 0 {
			return order
		}
		return cmp.Compare(a, b)
	})
}

func ComparePrefix(a, b netip.Prefix) int {
	if c := a.Addr().Compare(b.Addr()); c != 0 {
		return c
	}
	return cmp.Compare(a.Bits(), b.Bits())
}

func (d *Desired) ExplainPrefix(p netip.Prefix) (Choice, bool) {
	ch, ok := d.choices[p.Masked()]
	if !ok {
		return Choice{}, false
	}
	ch.Winner = CloneCandidate(ch.Winner)
	ch.Considered = slices.Clone(ch.Considered)
	for i := range ch.Considered {
		ch.Considered[i].FirstHops = slices.Clone(ch.Considered[i].FirstHops)
	}
	ch.Unreachable = slices.Clone(ch.Unreachable)
	return ch, true
}

func (d *Desired) Candidates() []Candidate {
	rows := make([]Candidate, 0, len(d.ordered))
	for _, p := range d.ordered {
		ch := d.choices[p]
		if ch.Valid {
			rows = append(rows, CloneCandidate(ch.Winner))
		}
	}
	return rows
}

func CloneCandidate(c Candidate) Candidate {
	c.Origins = slices.Clone(c.Origins)
	c.NextHops = slices.Clone(c.NextHops)
	return c
}

func Equal(a, b Candidate) bool {
	return a.Prefix == b.Prefix && a.Local == b.Local && a.Terminate == b.Terminate && a.Metric == b.Metric &&
		slices.Equal(a.Origins, b.Origins) && slices.Equal(a.NextHops, b.NextHops)
}
