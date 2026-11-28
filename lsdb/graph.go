package lsdb

import (
	"slices"

	"routequill/neighbor"
)

type Edge struct {
	From neighbor.RouterID `json:"from"`
	To   neighbor.RouterID `json:"to"`
	Link neighbor.LinkID   `json:"link,omitempty"`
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
			if !ok || !other.live || !claims(other.ad, id, l.Link) {
				continue
			}
			e := Edge{From: id, To: l.Peer, Link: l.Link, Cost: l.Cost}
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

func claims(ad Advertisement, id neighbor.RouterID, link neighbor.LinkID) bool {
	_, found := slices.BinarySearchFunc(ad.Links, Adjacency{Peer: id, Link: link}, func(l Adjacency, want Adjacency) int {
		if l.Peer != want.Peer {
			if l.Peer < want.Peer {
				return -1
			}
			return 1
		}
		return neighbor.CompareLinkIDs(l.Link, want.Link)
	})
	return found
}
