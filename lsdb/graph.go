package lsdb

import (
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
	in         map[neighbor.RouterID][]Edge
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

func (g *GraphView) EachIncoming(id neighbor.RouterID, use func(Edge)) {
	for _, e := range g.in[id] {
		use(e)
	}
}

func (g *GraphView) EachPrefix(use func(AnnouncedPrefix)) {
	for _, p := range g.prefixes {
		use(p)
	}
}

// EdgeDelta lists the directed edges that differ between two graph views.
// Added and Changed carry the newer cost, while Removed carries the older one.
type EdgeDelta struct {
	Added   []Edge
	Removed []Edge
	Changed []EdgeChange
}

// DiffEdges returns a stable, sorted delta from before to after. The views must
// describe the same snapshot ordering, which every projected view does.
func DiffEdges(before, after *GraphView) EdgeDelta {
	var delta EdgeDelta
	a, b := before.all, after.all
	for len(a) > 0 && len(b) > 0 {
		switch order := compareEdge(a[0], b[0]); {
		case order < 0:
			delta.Removed = append(delta.Removed, a[0])
			a = a[1:]
		case order > 0:
			delta.Added = append(delta.Added, b[0])
			b = b[1:]
		default:
			if a[0].Cost != b[0].Cost {
				delta.Changed = append(delta.Changed, EdgeChange{Before: a[0], After: b[0]})
			}
			a, b = a[1:], b[1:]
		}
	}
	delta.Removed = append(delta.Removed, a...)
	delta.Added = append(delta.Added, b...)
	return delta
}

// Affected returns the union of the directed endpoints named by the delta.
func (d EdgeDelta) Affected() []neighbor.RouterID {
	set := make(map[neighbor.RouterID]struct{})
	for _, e := range d.Added {
		set[e.From], set[e.To] = struct{}{}, struct{}{}
	}
	for _, e := range d.Removed {
		set[e.From], set[e.To] = struct{}{}, struct{}{}
	}
	for _, e := range d.Changed {
		set[e.Before.From], set[e.Before.To] = struct{}{}, struct{}{}
		set[e.After.From], set[e.After.To] = struct{}{}, struct{}{}
	}
	ids := make([]neighbor.RouterID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (d EdgeDelta) Empty() bool {
	return len(d.Added) == 0 && len(d.Removed) == 0 && len(d.Changed) == 0
}

func project(slots map[neighbor.RouterID]slot, previous *GraphView) *GraphView {
	g := &GraphView{out: make(map[neighbor.RouterID][]Edge), in: make(map[neighbor.RouterID][]Edge)}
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
			g.in[l.Peer] = append(g.in[l.Peer], e)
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
