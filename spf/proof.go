package spf

import (
	"fmt"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
)

// Witness is one least-cost walk per distinct eligible first hop.
type Witness struct {
	FirstHop neighbor.RouterID   `json:"first_hop"`
	Nodes    []neighbor.RouterID `json:"nodes"`
	Cost     uint64              `json:"cost"`
}

type Proof struct {
	Path      Path      `json:"path"`
	Witnesses []Witness `json:"witnesses"`
}

func (p *Paths) ExplainProof(g *lsdb.GraphView, target neighbor.RouterID) (Proof, error) {
	if g == nil || g.Revision() != p.revision {
		return Proof{}, fmt.Errorf("path proof requires the SPF input view")
	}
	path := p.ExplainPath(target)
	proof := Proof{Path: path, Witnesses: []Witness{}}
	for _, first := range path.FirstHops {
		nodes, err := p.walkFirst(target, first)
		if err != nil {
			return Proof{}, err
		}
		total, err := witnessCost(g, nodes)
		if err != nil {
			return Proof{}, err
		}
		if total != path.Distance {
			return Proof{}, fmt.Errorf("path witness for %s has cost %d, expected %d", target, total, path.Distance)
		}
		proof.Witnesses = append(proof.Witnesses, Witness{FirstHop: first, Nodes: nodes, Cost: total})
	}
	return proof, nil
}

func (p *Paths) walkFirst(target, first neighbor.RouterID) ([]neighbor.RouterID, error) {
	result := []neighbor.RouterID{target}
	for node := target; node != first; {
		current, ok := p.byRouter[node]
		if !ok || len(result) > len(p.byRouter) {
			return nil, fmt.Errorf("incomplete predecessor chain to %s", target)
		}
		found := false
		for _, parent := range current.Predecessors {
			pr := p.byRouter[parent]
			if parent != first && !slices.Contains(pr.FirstHops, first) {
				continue
			}
			node = parent
			result = append(result, node)
			found = true
			break
		}
		if !found {
			return nil, fmt.Errorf("no predecessor from first hop %s to %s", first, node)
		}
	}
	result = append(result, p.root)
	slices.Reverse(result)
	return result, nil
}

func witnessCost(g *lsdb.GraphView, nodes []neighbor.RouterID) (uint64, error) {
	var total uint64
	for i := 1; i < len(nodes); i++ {
		var cost uint32
		g.EachOutgoing(nodes[i-1], func(e lsdb.Edge) {
			if e.To == nodes[i] {
				cost = e.Cost
			}
		})
		if cost == 0 {
			return 0, fmt.Errorf("missing witness edge %s → %s", nodes[i-1], nodes[i])
		}
		value, ok := AddCost(total, cost)
		if !ok {
			return 0, fmt.Errorf("witness cost exceeds supported range")
		}
		total = value
	}
	return total, nil
}
