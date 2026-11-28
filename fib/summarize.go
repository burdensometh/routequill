package fib

import (
	"net/netip"
	"slices"

	"routequill/neighbor"
	"routequill/route"
)

// Group records one installed summary prefix and the original
// prefixes it replaces, so every summarized original stays
// individually readable from the installed image.
type Group struct {
	Summary netip.Prefix   `json:"summary"`
	Covered []netip.Prefix `json:"covered"`
}

// Summarize derives a smaller route set that forwards identically.
// Two sibling prefixes that completely cover their parent merge only
// when their delivery action and ordered first hops are identical.
// The summary carries the shared action and hops, the best covered
// metric and the union of the covered origins, so a lookup against
// the result selects the same delivery as longest match against the
// original routes — including when the parent has a route of its own,
// which the covering children always shadow. Eligible summaries merge
// upward in the same pass. Routes must be canonical; the result is in
// canonical order with one group per installed summary.
func Summarize(routes []route.Candidate) ([]route.Candidate, []Group) {
	set := make(map[netip.Prefix]*summarySlot, len(routes))
	count := make(map[int]int, 8)
	depth := 0
	for _, c := range routes {
		c.Prefix = netip.PrefixFrom(c.Prefix.Addr().Unmap(), c.Prefix.Bits()).Masked()
		set[c.Prefix] = &summarySlot{cand: route.CloneCandidate(c)}
		count[c.Prefix.Bits()]++
		depth = max(depth, c.Prefix.Bits())
	}
	for bits := depth; bits > 0; bits-- {
		if count[bits] < 2 {
			continue
		}
		level := make([]netip.Prefix, 0, count[bits])
		for p := range set {
			if p.Bits() == bits {
				level = append(level, p)
			}
		}
		slices.SortFunc(level, route.ComparePrefix)
		for _, p := range level {
			sib := sibling(p)
			a, b := set[p], set[sib]
			if a == nil || b == nil || a.cand.Local != b.cand.Local ||
				!slices.Equal(a.cand.NextHops, b.cand.NextHops) {
				continue
			}
			parent := netip.PrefixFrom(p.Addr(), bits-1).Masked()
			delete(set, p)
			delete(set, sib)
			set[parent] = &summarySlot{cand: route.Candidate{
				Prefix:   parent,
				Local:    a.cand.Local,
				Metric:   min(a.cand.Metric, b.cand.Metric),
				Origins:  unionOrigins(a.cand.Origins, b.cand.Origins),
				NextHops: a.cand.NextHops,
			}, lo: a, hi: b}
			count[bits] -= 2
			count[bits-1]++
		}
	}
	out := make([]route.Candidate, 0, len(set))
	var groups []Group
	for p, s := range set {
		out = append(out, s.cand)
		if s.lo != nil {
			groups = append(groups, Group{Summary: p, Covered: s.appendOriginals(nil)})
		}
	}
	slices.SortFunc(out, func(a, b route.Candidate) int { return route.ComparePrefix(a.Prefix, b.Prefix) })
	slices.SortFunc(groups, func(a, b Group) int { return route.ComparePrefix(a.Summary, b.Summary) })
	return out, groups
}

// summarySlot is a route being considered for summarization. Original
// routes have no merge children; a summary keeps the pair it merged
// so the originals it covers expand only if it stays installed.
type summarySlot struct {
	cand   route.Candidate
	lo, hi *summarySlot
}

func (s *summarySlot) appendOriginals(dst []netip.Prefix) []netip.Prefix {
	if s.lo == nil {
		return append(dst, s.cand.Prefix)
	}
	dst = s.lo.appendOriginals(dst)
	return s.hi.appendOriginals(dst)
}

// sibling returns the other half of the prefix's parent: the same
// length with the final network bit flipped. The prefix must be
// canonical and not a default route.
func sibling(p netip.Prefix) netip.Prefix {
	bit := uint(p.Bits() - 1)
	if p.Addr().Is4() {
		v := p.Addr().As4()
		v[bit/8] ^= 1 << (7 - bit%8)
		return netip.PrefixFrom(netip.AddrFrom4(v), p.Bits())
	}
	v := p.Addr().As16()
	v[bit/8] ^= 1 << (7 - bit%8)
	return netip.PrefixFrom(netip.AddrFrom16(v), p.Bits())
}

func unionOrigins(a, b []neighbor.RouterID) []neighbor.RouterID {
	if slices.Equal(a, b) {
		return a
	}
	out := make([]neighbor.RouterID, 0, len(a)+len(b))
	out = append(out, a...)
	out = append(out, b...)
	slices.Sort(out)
	return slices.Compact(out)
}
