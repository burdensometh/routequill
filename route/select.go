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
	Prefix   netip.Prefix        `json:"prefix"`
	Local    bool                `json:"local"`
	Metric   uint64              `json:"metric"`
	Origins  []neighbor.RouterID `json:"origins"`
	NextHops []neighbor.RouterID `json:"next_hops,omitempty"`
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
	// rows holds one Choice per advertised network in the same total order a
	// cold Select produces. A contiguous sorted slice lets an incremental
	// revision clone the rows (sharing immutable Choice slices) instead of
	// rebuilding a 100,000-entry map on a small prefix burst.
	rows []Choice
}

func (d *Desired) indexOf(prefix netip.Prefix) (int, bool) {
	return slices.BinarySearchFunc(d.rows, prefix, func(ch Choice, target netip.Prefix) int {
		return ComparePrefix(ch.Prefix, target)
	})
}

func Select(g *lsdb.GraphView, p *spf.Paths) (*Desired, error) {
	if g == nil || p == nil || g.Revision() != p.Revision() {
		return nil, fmt.Errorf("route selection requires the same graph and SPF view")
	}
	d := &Desired{Router: p.Root(), Revision: g.Revision()}
	cache := make(map[neighbor.RouterID]spf.Path)
	// GraphView prefixes are projected in origin then network order, so entries
	// for the same network are adjacent only after grouping by network; collect
	// partial choices keyed within this pass, then finalize in network order.
	partials := make(map[netip.Prefix]Choice)
	g.EachPrefix(func(item lsdb.AnnouncedPrefix) {
		partials[item.Network] = buildChoice(p, partials[item.Network], item, cache)
	})
	d.rows = make([]Choice, 0, len(partials))
	for network, choice := range partials {
		choice.Winner, choice.Valid = choose(d.Router, network, choice.Considered)
		d.rows = append(d.rows, choice)
	}
	slices.SortFunc(d.rows, func(a, b Choice) int { return ComparePrefix(a.Prefix, b.Prefix) })
	return d, nil
}

// buildChoice folds one announced contribution into the partial choice for its
// network. It is shared by the full and incremental selectors so both evaluate
// origins in the exact projected order of the graph view.
func buildChoice(p *spf.Paths, choice Choice, item lsdb.AnnouncedPrefix, cache map[neighbor.RouterID]spf.Path) Choice {
	choice.Prefix = item.Network
	hops, ok := cache[item.Origin]
	if !ok {
		// CachedPath shares immutable SPF slices; choices only ever read them,
		// so a burst of prefixes on one origin clones no first-hop arrays.
		hops = p.CachedPath(item.Origin)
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
	return choice
}

// SelectIncremental reselects only the networks touched by the prefix diff,
// reusing shortest paths computed for the previous graph view. It is the
// prefix-only counterpart of Select: the directed topology must be unchanged,
// so every reused path still describes the least-cost walk and its equal-cost
// first hops. Each affected network is rebuilt from the new view with the same
// per-origin ordering and choose rules as a cold Select, which keeps ties and
// the same-cost first hop identical. Networks absent from the new view lose
// their route, and untouched networks keep their previous choice verbatim.
//
// The previous Desired is never mutated. The new result is produced in one
// ordered merge between the untouched rows and the small set of rebuilt
// choices: a single contiguous allocation that shares the immutable Choice
// slices of untouched networks. Repeated slice inserts over 100,000 rows are
// avoided, so a 64-prefix burst stays linear instead of quadratic, while
// concurrent readers of the superseded result remain race-free.
func SelectIncremental(g *lsdb.GraphView, p *spf.Paths, previous *Desired, diff lsdb.PrefixDiff) (*Desired, error) {
	if g == nil || p == nil || previous == nil || g.Revision() != p.Revision() {
		return nil, fmt.Errorf("incremental selection requires the new view and its reused SPF paths")
	}
	if previous.Router != p.Root() {
		return nil, fmt.Errorf("incremental selection keeps the same computing router")
	}
	affected := diff.AffectedNetworks()
	if len(affected) == 0 {
		// A view can advance without any prefix contribution changing; the
		// previous choices stay valid and are shared into the new result.
		return &Desired{
			Router: previous.Router, Revision: g.Revision(),
			rows: slices.Clone(previous.rows),
		}, nil
	}
	affectedSet := make(map[netip.Prefix]struct{}, len(affected))
	for _, network := range affected {
		affectedSet[network] = struct{}{}
	}
	// Rebuild affected networks from scratch in the graph's projected order so
	// a removed origin can never linger in Considered, Unreachable or the winner.
	rebuilt := make(map[netip.Prefix]Choice, len(affected))
	cache := make(map[neighbor.RouterID]spf.Path)
	g.EachPrefix(func(item lsdb.AnnouncedPrefix) {
		if _, touched := affectedSet[item.Network]; !touched {
			return
		}
		rebuilt[item.Network] = buildChoice(p, rebuilt[item.Network], item, cache)
	})
	// Finalize rebuilt networks in affected order, which is already sorted by
	// network, so freshRows is a sorted slice ready for a single merge.
	freshRows := make([]Choice, 0, len(affected))
	for _, network := range affected {
		choice, advertised := rebuilt[network]
		if !advertised {
			continue
		}
		choice.Winner, choice.Valid = choose(previous.Router, network, choice.Considered)
		freshRows = append(freshRows, choice)
	}
	// One ordered merge: untouched previous rows (sharing their immutable
	// slices) interleaved with the rebuilt rows. Each input is visited once.
	merged := make([]Choice, 0, len(previous.rows)+len(freshRows))
	i, j := 0, 0
	for i < len(previous.rows) || j < len(freshRows) {
		if i < len(previous.rows) {
			if _, touched := affectedSet[previous.rows[i].Prefix]; touched {
				// An affected row is owned exclusively by freshRows; skip the
				// old one whether it is updated or fully withdrawn.
				i++
				continue
			}
		}
		switch {
		case j >= len(freshRows):
			merged = append(merged, previous.rows[i])
			i++
		case i >= len(previous.rows):
			merged = append(merged, freshRows[j])
			j++
		case ComparePrefix(freshRows[j].Prefix, previous.rows[i].Prefix) < 0:
			merged = append(merged, freshRows[j])
			j++
		default:
			merged = append(merged, previous.rows[i])
			i++
		}
	}
	return &Desired{Router: previous.Router, Revision: g.Revision(), rows: merged}, nil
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
	idx, ok := d.indexOf(p.Masked())
	if !ok {
		return Choice{}, false
	}
	ch := d.rows[idx]
	ch.Winner = CloneCandidate(ch.Winner)
	ch.Considered = slices.Clone(ch.Considered)
	for i := range ch.Considered {
		ch.Considered[i].FirstHops = slices.Clone(ch.Considered[i].FirstHops)
	}
	ch.Unreachable = slices.Clone(ch.Unreachable)
	return ch, true
}

func (d *Desired) Candidates() []Candidate {
	rows := make([]Candidate, 0, len(d.rows))
	for _, ch := range d.rows {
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
	return a.Prefix == b.Prefix && a.Local == b.Local && a.Metric == b.Metric &&
		slices.Equal(a.Origins, b.Origins) && slices.Equal(a.NextHops, b.NextHops)
}
