package spf

import (
	"container/heap"
	"fmt"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
)

type Path struct {
	Node         neighbor.RouterID   `json:"node"`
	Reachable    bool                `json:"reachable"`
	Distance     uint64              `json:"distance,omitempty"`
	Predecessors []neighbor.RouterID `json:"predecessors,omitempty"`
	FirstHops    []neighbor.RouterID `json:"first_hops,omitempty"`
}

type Stats struct {
	Expanded int `json:"expanded_nodes"`
	Scanned  int `json:"scanned_edges"`
	Reused   int `json:"reused_views,omitempty"`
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
		return path
	}
	return Path{Node: id}
}

// CachedPath returns the shortest-path entry for an origin sharing internal
// slices. Callers must treat the result as immutable; ExplainPath remains the
// safe choice when a private copy is needed. Route selection caches one entry
// per origin and only reads it, which keeps a 100,000-prefix burst on one
// origin from cloning the same first-hop slice 100,000 times.
func (p *Paths) CachedPath(id neighbor.RouterID) Path {
	if path, ok := p.byRouter[id]; ok {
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
			if c.id == root {
				first = []neighbor.RouterID{e.To}
			}
			if !found || previous.Distance > cost {
				result.byRouter[e.To] = Path{Node: e.To, Reachable: true, Distance: cost,
					Predecessors: []neighbor.RouterID{c.id}, FirstHops: slices.Clone(first)}
				heap.Push(q, work{id: e.To, distance: cost})
				return
			}
			// Positive weights guarantee all equal parents are expanded before To.
			previous.Predecessors = merge(previous.Predecessors, []neighbor.RouterID{c.id})
			previous.FirstHops = merge(previous.FirstHops, first)
			result.byRouter[e.To] = previous
		})
	}
	return result, nil
}

// Reuse returns the previous shortest-path tree pinned to the next graph view
// without running a new SPF. Reuse is valid only when the directed topology is
// byte-identical: GraphHash fingerprints every node, directed edge and edge
// cost. A prefix-only revision preserves all distances, predecessors and first
// hops, so the old tree still describes least-cost walks on the new view. Any
// edge change (including a cost edit) changes the hash and forces a fresh
// Calculate, even when the advertised prefix set is unchanged.
func Reuse(previous *Paths, next *lsdb.GraphView) (*Paths, bool) {
	if previous == nil || next == nil || !previous.root.Valid() {
		return nil, false
	}
	oldGraph := previous.revision
	if oldGraph.GraphHash == "" || oldGraph.GraphHash != next.Revision().GraphHash {
		return nil, false
	}
	if !next.Has(previous.root) {
		return nil, false
	}
	reused := &Paths{
		root:     previous.root,
		revision: next.Revision(),
		byRouter: previous.byRouter,
		stats:    Stats{Expanded: previous.stats.Expanded, Scanned: previous.stats.Scanned, Reused: 1},
	}
	return reused, true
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
