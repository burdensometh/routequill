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
	FirstEdges []spf.FirstEdge     `json:"first_edges,omitempty"`
}

// Candidate is one installed prefix. NextHops and NextLinks are aligned: each
// entry selects a neighbor over one independently identified parallel link.
// NextLinks is omitted when every selected link is the implicit single link,
// which keeps single-link images byte-for-byte compatible.
type Candidate struct {
	Prefix    netip.Prefix        `json:"prefix"`
	Local     bool                `json:"local"`
	Metric    uint64              `json:"metric"`
	Origins   []neighbor.RouterID `json:"origins"`
	NextHops  []neighbor.RouterID `json:"next_hops,omitempty"`
	NextLinks []neighbor.LinkID   `json:"next_links,omitempty"`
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
				FirstHops: hops.FirstHops, FirstEdges: hops.FirstEdges,
			})
		}
		d.choices[item.Network] = choice
	})
	for p, choice := range d.choices {
		choice.Winner, choice.Valid = choose(d.Router, p, choice.Considered)
		d.choices[p] = choice
		d.ordered = append(d.ordered, p)
	}
	slices.SortFunc(d.ordered, ComparePrefix)
	return d, nil
}

func choose(root neighbor.RouterID, prefix netip.Prefix, origins []OriginPath) (Candidate, bool) {
	if len(origins) == 0 {
		return Candidate{}, false
	}
	win := Candidate{Prefix: prefix, Metric: ^uint64(0)}
	edges := newEdgeSet()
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
			edges.reset()
		}
		win.Origins = append(win.Origins, p.Origin)
		for _, e := range p.FirstEdges {
			edges.add(e)
		}
	}
	slices.Sort(win.Origins)
	win.Origins = slices.Compact(win.Origins)
	ordered := edges.order(prefix)
	win.NextHops, win.NextLinks = ordered.split()
	return win, len(win.NextHops) > 0
}

type edgeSet struct {
	seen map[spf.FirstEdge]bool
	list []spf.FirstEdge
}

func newEdgeSet() *edgeSet { return &edgeSet{seen: make(map[spf.FirstEdge]bool)} }

func (e *edgeSet) add(edge spf.FirstEdge) {
	if e.seen[edge] {
		return
	}
	e.seen[edge] = true
	e.list = append(e.list, edge)
}

func (e *edgeSet) reset() {
	e.seen = make(map[spf.FirstEdge]bool)
	e.list = nil
}

// order returns the selected edges in the deterministic v1 flow order. The
// hash key for the implicit single link is exactly the historical
// "<prefix>/<router>" form, so existing ECMP assignments do not change.
func (e *edgeSet) order(prefix netip.Prefix) *edgeSet {
	keys := make(map[spf.FirstEdge][32]byte, len(e.list))
	for _, edge := range e.list {
		keys[edge] = edgeKey(prefix, edge)
	}
	slices.SortFunc(e.list, func(a, b spf.FirstEdge) int {
		ka, kb := keys[a], keys[b]
		if order := slices.Compare(ka[:], kb[:]); order != 0 {
			return order
		}
		if a.Router != b.Router {
			return cmp.Compare(a.Router, b.Router)
		}
		return neighbor.CompareLinkIDs(a.Link, b.Link)
	})
	return e
}

func edgeKey(prefix netip.Prefix, edge spf.FirstEdge) [32]byte {
	key := prefix.String() + "/" + string(edge.Router)
	if edge.Link != "" {
		key += "/" + string(edge.Link)
	}
	return sha256.Sum256([]byte(key))
}

// split produces the aligned next-hop and next-link vectors. The link vector is
// nil unless at least one selected edge has an explicit identity.
func (e *edgeSet) split() ([]neighbor.RouterID, []neighbor.LinkID) {
	hops := make([]neighbor.RouterID, 0, len(e.list))
	links := make([]neighbor.LinkID, 0, len(e.list))
	named := false
	for _, edge := range e.list {
		hops = append(hops, edge.Router)
		links = append(links, edge.Link)
		if edge.Link != "" {
			named = true
		}
	}
	if !named {
		return hops, nil
	}
	return hops, links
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
		ch.Considered[i].FirstEdges = slices.Clone(ch.Considered[i].FirstEdges)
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
	c.NextLinks = slices.Clone(c.NextLinks)
	return c
}

func Equal(a, b Candidate) bool {
	return a.Prefix == b.Prefix && a.Local == b.Local && a.Metric == b.Metric &&
		slices.Equal(a.Origins, b.Origins) && slices.Equal(a.NextHops, b.NextHops) &&
		slices.Equal(a.NextLinks, b.NextLinks)
}
