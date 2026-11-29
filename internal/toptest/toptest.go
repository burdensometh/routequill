// Package toptest builds a deterministic 1,024-router sparse topology and a
// fixed revision script. It exists so the SPF cost proof and the installed-FIB
// proof run against exactly the same topology and edit sequence.
package toptest

import (
	"fmt"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

// Step is one entry of the fixed edit script. The same direction is visited
// twice: first at Low, then at High, so a cost is lowered and raised again.
type Step struct {
	From, To int
	Low      uint32
	High     uint32
}

// RevisionSequence returns a 24-step script. Every edit is a single direction
// deep inside one hub block chain, so only a bounded suffix can be affected.
func RevisionSequence(size int) []Step {
	anchors := []struct{ from, to int }{
		{0, 1},
		{40, 41},
		{128 + 60, 128 + 61},
		{256 + 90, 256 + 91},
		{384 + 20, 384 + 21},
		{512 + 100, 512 + 101},
		{640 + 50, 640 + 51},
		{768 + 70, 768 + 71},
		{896 + 30, 896 + 31},
		{896 + 110, 896 + 111},
		{512 + 30, 512 + 31},
		{256 + 10, 256 + 11},
	}
	// The chain starts at cost 2 and the hub entry at 5, so 1 and 7 are always
	// a real edit: every visit lowers the direction, then raises it.
	steps := make([]Step, 0, 2*len(anchors))
	for _, a := range anchors {
		steps = append(steps,
			Step{From: a.from, To: a.to, Low: 1, High: 7},
			Step{From: a.from, To: a.to, Low: 1, High: 7},
		)
	}
	return steps
}

// Network owns one database plus the advertised link costs for a fixed set of
// routers. Apply mutates a single direction and republishes that origin.
type Network struct {
	db    *lsdb.Database
	ids   []neighbor.RouterID
	links map[neighbor.RouterID]map[neighbor.RouterID]uint32
	seq   map[neighbor.RouterID]uint64
}

// Build creates the topology: a chain of hubs, each with a local chain of
// stubs. Interior chain edges are cheap, the hub entry is dearer, so a change
// deep in a chain displaces only its own suffix.
func Build(size int) (*Network, error) {
	n := &Network{db: lsdb.New(), ids: make([]neighbor.RouterID, size),
		links: make(map[neighbor.RouterID]map[neighbor.RouterID]uint32, size),
		seq:   make(map[neighbor.RouterID]uint64)}
	for i := range n.ids {
		n.ids[i] = neighbor.RouterID(fmt.Sprintf("R%04d", i))
	}
	for _, id := range n.ids {
		n.links[id] = make(map[neighbor.RouterID]uint32)
	}
	connect := func(a, b neighbor.RouterID, ab, ba uint32) {
		n.links[a][b], n.links[b][a] = ab, ba
	}
	const block = 128
	for h := block; h < size; h += block {
		connect(n.ids[h-block], n.ids[h], uint32(2+h/block%3), uint32(3+h/block%4))
	}
	for h := 0; h < size; h += block {
		connect(n.ids[h], n.ids[h+1], 5, 4)
		for k := 1; h+k+1 < size && k+1 < block; k++ {
			connect(n.ids[h+k], n.ids[h+k+1], 2, 2)
		}
	}
	for _, id := range n.ids {
		if err := n.publish(id); err != nil {
			return nil, err
		}
	}
	return n, nil
}

func (n *Network) IDs() []neighbor.RouterID { return n.ids }

func (n *Network) DB() *lsdb.Database { return n.db }

func (n *Network) Graph() *lsdb.GraphView { return n.db.Snapshot() }

// SetCost changes one directed link and republishes its origin.
func (n *Network) SetCost(from, to neighbor.RouterID, cost uint32) error {
	n.links[from][to] = cost
	return n.publish(from)
}

// Remove drops one directed link and republishes its origin.
func (n *Network) Remove(from, to neighbor.RouterID) error {
	delete(n.links[from], to)
	return n.publish(from)
}

// Apply executes one scripted step. It returns the pair of endpoints touched.
func (n *Network) Apply(step Step, raise bool) (neighbor.RouterID, neighbor.RouterID, error) {
	from, to := n.ids[step.From%len(n.ids)], n.ids[step.To%len(n.ids)]
	cost := step.Low
	if raise {
		cost = step.High
	}
	return from, to, n.SetCost(from, to, cost)
}

func (n *Network) publish(id neighbor.RouterID) error {
	n.seq[id]++
	a := lsdb.Advertisement{Origin: id, Version: lsdb.Version{Incarnation: 1, Sequence: n.seq[id]},
		ValidForMS: 600_000}
	for peer, cost := range n.links[id] {
		a.Links = append(a.Links, lsdb.Adjacency{Peer: peer, Cost: cost})
	}
	rec, err := n.db.ApplyOrigin(lsdb.Envelope{Advertisement: a}, time.Unix(100, 0))
	if err != nil {
		return err
	}
	if rec.Disposition != lsdb.Accepted {
		return fmt.Errorf("advertisement for %s was %s", id, rec.Disposition)
	}
	return nil
}
