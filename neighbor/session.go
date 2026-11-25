package neighbor

import (
	"fmt"
	"slices"
	"sync"
	"time"
)

type Hello struct {
	Router      RouterID `json:"router"`
	Incarnation uint64   `json:"incarnation"`
	Sequence    uint64   `json:"sequence"`
}

type Session struct {
	Peer          RouterID  `json:"peer"`
	Cost          uint32    `json:"cost"`
	Enabled       bool      `json:"enabled"`
	Up            bool      `json:"up"`
	Generation    uint64    `json:"generation"`
	Incarnation   uint64    `json:"peer_incarnation"`
	Sequence      uint64    `json:"peer_sequence"`
	FirstSequence uint64    `json:"first_greeting_sequence"`
	Deadline      time.Time `json:"deadline,omitempty"`
}

type Change struct {
	Before Session
	After  Session
}

func (c Change) GraphChanged() bool {
	return c.Before.Up != c.After.Up || (c.After.Up && c.Before.Cost != c.After.Cost)
}

type Table struct {
	mu    sync.RWMutex
	hold  time.Duration
	peers map[RouterID]Session
}

func New(costs map[RouterID]uint32, hold time.Duration) *Table {
	t := &Table{hold: hold, peers: make(map[RouterID]Session, len(costs))}
	for peer, cost := range costs {
		t.peers[peer] = Session{Peer: peer, Cost: cost, Enabled: true}
	}
	return t
}

// ReceiveHello accepts only the configured sender, fencing old incarnations
// and duplicate greetings even if the previous session has expired.
func (t *Table) ReceiveHello(sender RouterID, h Hello, now time.Time) (Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	before, found := t.peers[sender]
	if !found || h.Router != sender || h.Incarnation == 0 || h.Sequence == 0 {
		return Change{}, fmt.Errorf("unexpected hello for %s", sender)
	}
	if !before.Enabled || h.Incarnation < before.Incarnation ||
		(h.Incarnation == before.Incarnation && h.Sequence <= before.Sequence) {
		return Change{before, before}, nil
	}
	next := before
	if !before.Up || h.Incarnation != before.Incarnation || !before.Deadline.After(now) {
		next.Generation++
		next.FirstSequence = h.Sequence
	}
	next.Up = true
	next.Incarnation = h.Incarnation
	next.Sequence = h.Sequence
	next.Deadline = now.Add(t.hold)
	t.peers[sender] = next
	return Change{before, next}, nil
}

func (t *Table) SetEnabled(peer RouterID, enabled bool) (Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	before, ok := t.peers[peer]
	if !ok {
		return Change{}, fmt.Errorf("router %s is not an adjacent peer", peer)
	}
	next := before
	next.Enabled = enabled
	if !enabled {
		next.Up = false
		next.Deadline = time.Time{}
	}
	t.peers[peer] = next
	return Change{before, next}, nil
}

func (t *Table) SetCost(peer RouterID, cost uint32) (Change, error) {
	if cost == 0 {
		return Change{}, fmt.Errorf("link cost must be positive")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	before, ok := t.peers[peer]
	if !ok {
		return Change{}, fmt.Errorf("router %s is not an adjacent peer", peer)
	}
	next := before
	next.Cost = cost
	t.peers[peer] = next
	return Change{before, next}, nil
}

func (t *Table) AdvanceTime(now time.Time) []Change {
	t.mu.Lock()
	defer t.mu.Unlock()
	var changes []Change
	for id, before := range t.peers {
		if !before.Up || before.Deadline.After(now) {
			continue
		}
		next := before
		next.Up = false
		next.Deadline = time.Time{}
		t.peers[id] = next
		changes = append(changes, Change{before, next})
	}
	slices.SortFunc(changes, func(a, b Change) int {
		return compareID(a.After.Peer, b.After.Peer)
	})
	return changes
}

func (t *Table) Session(peer RouterID) (Session, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	value, ok := t.peers[peer]
	return value, ok
}

func (t *Table) Sessions() []Session {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]Session, 0, len(t.peers))
	for _, s := range t.peers {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Session) int { return compareID(a.Peer, b.Peer) })
	return out
}

func compareID(a, b RouterID) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}
