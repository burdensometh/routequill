package spf

import (
	"container/heap"
	"fmt"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
)

const unreachable = ^uint64(0)

// CalculateIncremental revisits only the part of the shortest-path result that
// the directed edge changes between before and after can disturb. It produces
// exactly the same distances, predecessor sets and first hops as Calculate on
// after, but expands far fewer nodes and relaxes far fewer edges when the
// change is local.
//
// The previous result must have been computed for before and for the same root.
// If that contract does not hold the function falls back to a full Calculate.
func CalculateIncremental(previous *Paths, before, after *lsdb.GraphView, root neighbor.RouterID) (*Paths, error) {
	if after == nil || !root.Valid() {
		return nil, fmt.Errorf("incremental SPF requires a graph and valid root")
	}
	if previous == nil || before == nil || previous.root != root ||
		previous.revision != before.Revision() || before.Revision() == after.Revision() {
		return Calculate(after, root)
	}
	result := &Paths{root: root, revision: after.Revision(), incremental: true,
		byRouter: make(map[neighbor.RouterID]Path, len(previous.byRouter))}
	if !after.Has(root) {
		return result, nil
	}
	delta := lsdb.DiffEdges(before, after)
	result.stats.Diffed = len(delta.Added) + len(delta.Removed) + len(delta.Changed)

	// Start from the previous answer; keep every node that still exists.
	for id, path := range previous.byRouter {
		if after.Has(id) {
			result.byRouter[id] = path
		}
	}

	// A change at the head of a subtree can remove the only route into it, so
	// mark the whole affected subtree. Distance decreases and equal-cost
	// additions are caught later by relaxing settled nodes into clean ones.
	children := make(map[neighbor.RouterID][]neighbor.RouterID, len(previous.byRouter))
	for id, path := range previous.byRouter {
		for _, parent := range path.Predecessors {
			children[parent] = append(children[parent], id)
		}
	}
	dirty := make(map[neighbor.RouterID]bool)
	var markDescendants func(neighbor.RouterID)
	markDescendants = func(id neighbor.RouterID) {
		stack := []neighbor.RouterID{id}
		for len(stack) > 0 {
			node := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if dirty[node] || !after.Has(node) {
				continue
			}
			dirty[node] = true
			stack = append(stack, children[node]...)
		}
	}
	// An edge that ends at the root cannot change any path out of the root, so
	// it must not dirty the root's own subtree. Every other changed directed
	// edge can only disturb the destination and what lies below it.
	affect := func(e lsdb.Edge) {
		if e.To != root {
			markDescendants(e.To)
		}
	}
	for _, e := range delta.Added {
		affect(e)
	}
	for _, e := range delta.Removed {
		affect(e)
	}
	for _, change := range delta.Changed {
		affect(change.After)
	}

	tentative := make(map[neighbor.RouterID]uint64, len(dirty))
	q := &minQueue{}
	for id := range dirty {
		tentative[id] = unreachable
		delete(result.byRouter, id)
	}
	// Seed every dirty node from its still-final clean parents. Dirty parents
	// are settled later and relax into the node through the heap.
	for id := range dirty {
		var best uint64 = unreachable
		if id == root {
			best = 0
		}
		after.EachIncoming(id, func(e lsdb.Edge) {
			result.stats.Scanned++
			parent, ok := result.byRouter[e.From]
			if !ok || !parent.Reachable {
				return
			}
			if cost, ok := AddCost(parent.Distance, e.Cost); ok && cost < best {
				best = cost
			}
		})
		tentative[id] = best
		if best != unreachable {
			heap.Push(q, work{id: id, distance: best})
		}
	}

	// Clean nodes that keep their distance but gain an equal-cost parent get
	// their predecessor and first-hop sets repaired afterwards.
	hopDirty := make(map[neighbor.RouterID]bool)
	for q.Len() > 0 {
		current := heap.Pop(q).(work)
		if current.distance != tentative[current.id] {
			continue
		}
		if current.id == root {
			current.distance = 0
		}
		preds, hops := result.settle(after, current.id, current.distance, root, &result.stats)
		result.byRouter[current.id] = Path{Node: current.id, Reachable: true, Distance: current.distance,
			Predecessors: preds, FirstHops: hops}
		result.stats.Expanded++
		after.EachOutgoing(current.id, func(e lsdb.Edge) {
			result.stats.Scanned++
			cost, ok := AddCost(current.distance, e.Cost)
			if !ok {
				return
			}
			if dirty[e.To] {
				if cost < tentative[e.To] {
					tentative[e.To] = cost
					heap.Push(q, work{id: e.To, distance: cost})
				}
				return
			}
			path, found := result.byRouter[e.To]
			switch {
			case !found || cost < path.Distance:
				// A clean node gains a strictly shorter path through the
				// recomputed region. Its descendants still resolve through the
				// heap because positive costs order parents before children.
				dirty[e.To] = true
				tentative[e.To] = cost
				delete(result.byRouter, e.To)
				heap.Push(q, work{id: e.To, distance: cost})
			case cost == path.Distance:
				hopDirty[e.To] = true
			}
		})
	}

	repairHops(result, after, root, hopDirty)
	return result, nil
}

// repairHops rebuilds the predecessor and first-hop sets of clean nodes whose
// equal-cost parent set changed, then propagates a changed first-hop set to the
// successors that inherited it. Every distance is final, so one settle per
// changed node is enough.
func repairHops(result *Paths, after *lsdb.GraphView, root neighbor.RouterID, hopDirty map[neighbor.RouterID]bool) {
	if len(hopDirty) == 0 {
		return
	}
	pending := make([]neighbor.RouterID, 0, len(hopDirty))
	for id := range hopDirty {
		pending = append(pending, id)
	}
	slices.Sort(pending)
	queued := make(map[neighbor.RouterID]bool, len(pending))
	for _, id := range pending {
		queued[id] = true
	}
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		queued[id] = false
		path, ok := result.byRouter[id]
		if !ok || id == root {
			continue
		}
		preds, hops := result.settle(after, id, path.Distance, root, &result.stats)
		if slices.Equal(preds, path.Predecessors) && slices.Equal(hops, path.FirstHops) {
			continue
		}
		path.Predecessors, path.FirstHops = preds, hops
		result.byRouter[id] = path
		after.EachOutgoing(id, func(e lsdb.Edge) {
			result.stats.Scanned++
			cost, ok := AddCost(path.Distance, e.Cost)
			if !ok {
				return
			}
			next, found := result.byRouter[e.To]
			if !found || next.Distance != cost || queued[e.To] {
				return
			}
			queued[e.To] = true
			pending = append(pending, e.To)
		})
	}
}

// settle scans the incoming edges of id and derives the complete predecessor
// and first-hop sets for the already-final distance. Every parent with a
// shorter distance has been settled at this point, so no ordering assumption
// remains.
func (p *Paths) settle(after *lsdb.GraphView, id neighbor.RouterID, distance uint64, root neighbor.RouterID, stats *Stats) ([]neighbor.RouterID, []neighbor.RouterID) {
	if id == root {
		return nil, nil
	}
	var preds, hops []neighbor.RouterID
	after.EachIncoming(id, func(e lsdb.Edge) {
		stats.Scanned++
		parent, ok := p.byRouter[e.From]
		if !ok || !parent.Reachable {
			return
		}
		cost, ok := AddCost(parent.Distance, e.Cost)
		if !ok || cost != distance {
			return
		}
		preds = append(preds, e.From)
		if e.From == root {
			hops = append(hops, id)
		} else {
			hops = append(hops, parent.FirstHops...)
		}
	})
	slices.Sort(preds)
	preds = slices.Compact(preds)
	slices.Sort(hops)
	hops = slices.Compact(hops)
	return preds, hops
}
