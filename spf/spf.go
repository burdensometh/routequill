package spf

import (
	"container/heap"
	"fmt"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
)

type FirstEdge struct {
	Router neighbor.RouterID `json:"router"`
	Link   neighbor.LinkID   `json:"link,omitempty"`
}

type Path struct {
	Node         neighbor.RouterID   `json:"node"`
	Reachable    bool                `json:"reachable"`
	Distance     uint64              `json:"distance,omitempty"`
	Predecessors []neighbor.RouterID `json:"predecessors,omitempty"`
	FirstHops    []neighbor.RouterID `json:"first_hops,omitempty"`
	FirstEdges   []FirstEdge         `json:"first_edges,omitempty"`
}

type Stats struct {
	Expanded int `json:"expanded_nodes"`
	Scanned  int `json:"scanned_edges"`
}

type Paths struct {
	root     neighbor.RouterID
	revision lsdb.Revision
	byRouter map[neighbor.RouterID]Path
	stats    Stats
}

func (p *Paths) Root() neighbor.RouterID { return p.root }
func (p *Paths) Revision() lsdb.Revision { return p.revision }
func (p *Paths) Stats() Stats            { return p.stats }

func (p *Paths) Range(use func(Path)) {
	ids := make([]neighbor.RouterID, 0, len(p.byRouter))
	for id := range p.byRouter {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		use(p.ExplainPath(id))
	}
}

func (p *Paths) ExplainPath(id neighbor.RouterID) Path {
	if path, ok := p.byRouter[id]; ok {
		path.Predecessors = slices.Clone(path.Predecessors)
		path.FirstHops = slices.Clone(path.FirstHops)
		path.FirstEdges = slices.Clone(path.FirstEdges)
		return path
	}
	return Path{Node: id}
}

func AddCost(total uint64, cost uint32) (uint64, bool) {
	if ^uint64(0)-total < uint64(cost) {
		return 0, false
	}
	return total + uint64(cost), true
}

func Calculate(g *lsdb.GraphView, root neighbor.RouterID) (*Paths, error) {
	if g == nil || !root.Valid() {
		return nil, fmt.Errorf("SPF requires a graph and valid root")
	}
	result := &Paths{root: root, revision: g.Revision(), byRouter: make(map[neighbor.RouterID]Path)}
	if !g.Has(root) {
		return result, nil
	}
	result.byRouter[root] = Path{Node: root, Reachable: true}
	q := &minQueue{{id: root}}
	for q.Len() > 0 {
		c := heap.Pop(q).(work)
		path := result.byRouter[c.id]
		if c.distance != path.Distance {
			continue
		}
		result.stats.Expanded++
		g.EachOutgoing(c.id, func(e lsdb.Edge) {
			result.stats.Scanned++
			cost, ok := AddCost(path.Distance, e.Cost)
			if !ok {
				return
			}
			previous, found := result.byRouter[e.To]
			if found && previous.Distance < cost {
				return
			}
			first := path.FirstHops
			firstEdges := path.FirstEdges
			if c.id == root {
				first = []neighbor.RouterID{e.To}
				firstEdges = []FirstEdge{{Router: e.To, Link: e.Link}}
			}
			if !found || previous.Distance > cost {
				result.byRouter[e.To] = Path{Node: e.To, Reachable: true, Distance: cost,
					Predecessors: []neighbor.RouterID{c.id}, FirstHops: slices.Clone(first),
					FirstEdges: slices.Clone(firstEdges)}
				heap.Push(q, work{id: e.To, distance: cost})
				return
			}
			// Positive weights guarantee all equal parents are expanded before To.
			previous.Predecessors = merge(previous.Predecessors, []neighbor.RouterID{c.id})
			// Deduplicate by full identity: parallel links to the same router are
			// distinct first hops even though they share a router ID.
			previous.FirstEdges = mergeEdges(previous.FirstEdges, firstEdges)
			previous.FirstHops = firstHops(previous.FirstEdges)
			result.byRouter[e.To] = previous
		})
	}
	return result, nil
}

func mergeEdges(a, b []FirstEdge) []FirstEdge {
	out := make([]FirstEdge, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch order := compareFirstEdge(a[0], b[0]); {
		case order < 0:
			out = append(out, a[0])
			a = a[1:]
		case order > 0:
			out = append(out, b[0])
			b = b[1:]
		default:
			out = append(out, a[0])
			a, b = a[1:], b[1:]
		}
	}
	out = append(out, a...)
	return append(out, b...)
}

func compareFirstEdge(x, y FirstEdge) int {
	if x.Router != y.Router {
		if x.Router < y.Router {
			return -1
		}
		return 1
	}
	return neighbor.CompareLinkIDs(x.Link, y.Link)
}

func merge(a, b []neighbor.RouterID) []neighbor.RouterID {
	out := make([]neighbor.RouterID, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch {
		case a[0] < b[0]:
			out = append(out, a[0])
			a = a[1:]
		case a[0] > b[0]:
			out = append(out, b[0])
			b = b[1:]
		default:
			out = append(out, a[0])
			a, b = a[1:], b[1:]
		}
	}
	out = append(out, a...)
	return append(out, b...)
}

// firstHops projects the deduplicated first edges back to a router-only vector,
// preserving one entry per distinct first hop for router-level consumers.
func firstHops(edges []FirstEdge) []neighbor.RouterID {
	out := make([]neighbor.RouterID, 0, len(edges))
	for _, e := range edges {
		if len(out) == 0 || out[len(out)-1] != e.Router {
			out = append(out, e.Router)
		}
	}
	return out
}

type work struct {
	id       neighbor.RouterID
	distance uint64
}

type minQueue []work

func (q minQueue) Len() int { return len(q) }

func (q minQueue) Less(i, j int) bool {
	if q[i].distance != q[j].distance {
		return q[i].distance < q[j].distance
	}
	return q[i].id < q[j].id
}

func (q minQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }

func (q *minQueue) Push(x any) { *q = append(*q, x.(work)) }

func (q *minQueue) Pop() any {
	last := len(*q) - 1
	value := (*q)[last]
	*q = (*q)[:last]
	return value
}
