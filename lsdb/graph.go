package lsdb

import (
	"net/netip"
	"slices"

	"routequill/neighbor"
)

type Edge struct {
	From neighbor.RouterID `json:"from"`
	To   neighbor.RouterID `json:"to"`
	Cost uint32            `json:"cost"`
}

type AnnouncedPrefix struct {
	Origin neighbor.RouterID `json:"origin"`
	neighbor.Prefix
}

type Revision struct {
	View       uint64 `json:"view"`
	Graph      uint64 `json:"graph"`
	Prefixes   uint64 `json:"prefixes"`
	Signature  string `json:"signature"`
	GraphHash  string `json:"graph_hash"`
	PrefixHash string `json:"prefix_hash"`
}

type GraphView struct {
	revision   Revision
	nodes      []neighbor.RouterID
	out        map[neighbor.RouterID][]Edge
	all        []Edge
	prefixes   []AnnouncedPrefix
	watermarks []Watermark
}

func (g *GraphView) Revision() Revision { return g.revision }

func (g *GraphView) Nodes() []neighbor.RouterID { return slices.Clone(g.nodes) }

func (g *GraphView) Edges() []Edge { return slices.Clone(g.all) }

func (g *GraphView) Outgoing(id neighbor.RouterID) []Edge { return slices.Clone(g.out[id]) }

func (g *GraphView) Prefixes() []AnnouncedPrefix { return slices.Clone(g.prefixes) }

func (g *GraphView) Watermarks() []Watermark { return slices.Clone(g.watermarks) }

func (g *GraphView) Has(id neighbor.RouterID) bool {
	_, found := slices.BinarySearch(g.nodes, id)
	return found
}

func (g *GraphView) EachOutgoing(id neighbor.RouterID, use func(Edge)) {
	for _, e := range g.out[id] {
		use(e)
	}
}

func (g *GraphView) EachPrefix(use func(AnnouncedPrefix)) {
	for _, p := range g.prefixes {
		use(p)
	}
}

// PrefixEntry identifies one origin's contribution to a network. Prefix views
// are projected in a deterministic origin then prefix order, so entries from
// any two GraphViews can be diffed with a sorted merge.
type PrefixEntry struct {
	Origin  neighbor.RouterID
	Network netip.Prefix
	Cost    uint32
}

// PrefixDiff describes the prefix contributions that changed between two
// consecutive graph views. Changed covers an origin's cost adjustment as well
// as a contribution disappearing from one origin while another still serves
// the same network.
type PrefixDiff struct {
	Added   []PrefixEntry
	Removed []PrefixEntry
	Changed []PrefixEntry
}

func entryOf(item AnnouncedPrefix) PrefixEntry {
	return PrefixEntry{Origin: item.Origin, Network: item.Network, Cost: item.Cost}
}

// CompareNetwork orders prefixes the same way advertisements and FIB outputs do.
func CompareNetwork(a, b netip.Prefix) int {
	if c := a.Addr().Compare(b.Addr()); c != 0 {
		return c
	}
	if a.Bits() < b.Bits() {
		return -1
	}
	if a.Bits() > b.Bits() {
		return 1
	}
	return 0
}

// DiffPrefixes compares two graph views in projected order. It walks the two
// sorted prefix slices with index cursors, so unchanged entries cost no
// allocation; only the actually added, removed or cost-changed contributions
// are materialized. A 64-prefix revision against 100,000 announcements is
// therefore linear with a tiny, change-sized allocation footprint.
func DiffPrefixes(before, after *GraphView) PrefixDiff {
	var diff PrefixDiff
	if before == nil || after == nil {
		return diff
	}
	i, j := 0, 0
	for i < len(before.prefixes) && j < len(after.prefixes) {
		oldItem, newItem := before.prefixes[i], after.prefixes[j]
		switch comparePrefixItem(oldItem, newItem) {
		case -1:
			diff.Removed = append(diff.Removed, entryOf(oldItem))
			i++
		case 1:
			diff.Added = append(diff.Added, entryOf(newItem))
			j++
		default:
			if oldItem.Cost != newItem.Cost {
				diff.Changed = append(diff.Changed, entryOf(newItem))
			}
			i++
			j++
		}
	}
	for ; i < len(before.prefixes); i++ {
		diff.Removed = append(diff.Removed, entryOf(before.prefixes[i]))
	}
	for ; j < len(after.prefixes); j++ {
		diff.Added = append(diff.Added, entryOf(after.prefixes[j]))
	}
	return diff
}

func comparePrefixItem(a, b AnnouncedPrefix) int {
	switch {
	case a.Origin < b.Origin:
		return -1
	case a.Origin > b.Origin:
		return 1
	}
	return CompareNetwork(a.Network, b.Network)
}

// AffectedNetworks returns every network touched by a prefix diff. A network
// whose only contribution was removed must be re-evaluated so its stale route
// is withdrawn; networks with new or changed contributions need reselection.
func (d PrefixDiff) AffectedNetworks() []netip.Prefix {
	seen := make(map[netip.Prefix]struct{})
	var out []netip.Prefix
	note := func(n netip.Prefix) {
		if _, ok := seen[n]; ok {
			return
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	for _, e := range d.Added {
		note(e.Network)
	}
	for _, e := range d.Removed {
		note(e.Network)
	}
	for _, e := range d.Changed {
		note(e.Network)
	}
	slices.SortFunc(out, CompareNetwork)
	return out
}

func project(slots map[neighbor.RouterID]slot, previous *GraphView) *GraphView {
	g := &GraphView{out: make(map[neighbor.RouterID][]Edge)}
	origins := make([]neighbor.RouterID, 0, len(slots))
	for id := range slots {
		origins = append(origins, id)
	}
	slices.Sort(origins)
	for _, id := range origins {
		current := slots[id]
		g.watermarks = append(g.watermarks, Watermark{
			Origin: id, Version: current.ad.Version, Digest: current.digest, Live: current.live,
		})
		if !current.live {
			continue
		}
		g.nodes = append(g.nodes, id)
		for _, l := range current.ad.Links {
			other, ok := slots[l.Peer]
			if !ok || !other.live || !claims(other.ad, id) {
				continue
			}
			e := Edge{From: id, To: l.Peer, Cost: l.Cost}
			g.out[id] = append(g.out[id], e)
			g.all = append(g.all, e)
		}
		for _, p := range current.ad.Prefixes {
			g.prefixes = append(g.prefixes, AnnouncedPrefix{Origin: id, Prefix: p})
		}
	}
	g.revision.GraphHash = fingerprint(struct {
		Nodes []neighbor.RouterID
		Edges []Edge
	}{g.nodes, g.all})
	g.revision.PrefixHash = fingerprint(g.prefixes)
	g.revision.Signature = fingerprint(g.watermarks)
	if previous == nil {
		return g
	}
	g.revision.View = previous.revision.View + 1
	g.revision.Graph = previous.revision.Graph
	g.revision.Prefixes = previous.revision.Prefixes
	if g.revision.GraphHash != previous.revision.GraphHash {
		g.revision.Graph++
	}
	if g.revision.PrefixHash != previous.revision.PrefixHash {
		g.revision.Prefixes++
	}
	return g
}

func claims(ad Advertisement, id neighbor.RouterID) bool {
	_, found := slices.BinarySearchFunc(ad.Links, id, func(l Adjacency, id neighbor.RouterID) int {
		switch {
		case l.Peer < id:
			return -1
		case l.Peer > id:
			return 1
		default:
			return 0
		}
	})
	return found
}
