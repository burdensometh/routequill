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

// Session is one local adjacency. Parallel adjacencies to the same peer are
// distinct sessions because they carry an independent link identity.
type Session struct {
	Peer          RouterID  `json:"peer"`
	Link          LinkID    `json:"link,omitempty"`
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
	peers map[LinkKey]Session
}

// New builds a table whose peers each have the implicit single link. It keeps
// the constructor used by single-link topology callers.
func New(costs map[RouterID]uint32, hold time.Duration) *Table {
	links := make(map[LinkKey]uint32, len(costs))
	for peer, cost := range costs {
		links[LinkKey{Peer: peer}] = cost
	}
	return NewLinks(links, hold)
}

// NewLinks builds one session per configured link identity.
func NewLinks(costs map[LinkKey]uint32, hold time.Duration) *Table {
	t := &Table{hold: hold, peers: make(map[LinkKey]Session, len(costs))}
	for key, cost := range costs {
		t.peers[key] = Session{Peer: key.Peer, Link: key.Link, Cost: cost, Enabled: true}
	}
	return t
}

// ReceiveHello is the single-session form kept for callers with one link per
// peer. A greeting is a peer-level signal: it fences and refreshes every
// configured link session for that sender.
func (t *Table) ReceiveHello(sender RouterID, h Hello, now time.Time) (Change, error) {
	changes, err := t.ReceiveHelloLinks(sender, h, now)
	if err != nil {
		return Change{}, err
	}
	if len(changes) > 0 {
		return changes[0], nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	before, ok := t.first(sender)
	if !ok {
		return Change{}, fmt.Errorf("unexpected hello for %s", sender)
	}
	return Change{before, before}, nil
}

// ReceiveHelloLinks applies one greeting to every link session of the sender.
// Older incarnations and duplicate greetings never extend a session. A
// disabled link records the watermark but stays down, so a greeting cannot
// revive an administratively closed link.
func (t *Table) ReceiveHelloLinks(sender RouterID, h Hello, now time.Time) ([]Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	keys := t.keysOf(sender)
	if len(keys) == 0 || h.Router != sender || h.Incarnation == 0 || h.Sequence == 0 {
		return nil, fmt.Errorf("unexpected hello for %s", sender)
	}
	current := t.peers[keys[0]]
	if h.Incarnation < current.Incarnation ||
		(h.Incarnation == current.Incarnation && h.Sequence <= current.Sequence) {
		return nil, nil
	}
	changes := make([]Change, 0, len(keys))
	for _, key := range keys {
		before := t.peers[key]
		next := before
		next.Incarnation = h.Incarnation
		next.Sequence = h.Sequence
		if before.Enabled {
			if !before.Up || h.Incarnation != before.Incarnation || !before.Deadline.After(now) {
				next.Generation++
				next.FirstSequence = h.Sequence
			}
			next.Up = true
			next.Deadline = now.Add(t.hold)
		} else {
			next.Up = false
			next.Deadline = time.Time{}
		}
		t.peers[key] = next
		changes = append(changes, Change{before, next})
	}
	return changes, nil
}

func (t *Table) keysOf(peer RouterID) []LinkKey {
	var keys []LinkKey
	for key := range t.peers {
		if key.Peer == peer {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, orderKey)
	return keys
}

func (t *Table) first(peer RouterID) (Session, bool) {
	if s, ok := t.peers[LinkKey{Peer: peer}]; ok {
		return s, true
	}
	keys := t.keysOf(peer)
	if len(keys) == 0 {
		return Session{}, false
	}
	return t.peers[keys[0]], true
}

// SetEnabled and SetCost address the implicit single link. Parallel topologies
// use SetLinkEnabled and SetLinkCost with an explicit identity.
func (t *Table) SetEnabled(peer RouterID, enabled bool) (Change, error) {
	if t.has(peer, "") {
		return t.SetLinkEnabled(peer, "", enabled)
	}
	return t.setAnyEnabled(peer, enabled)
}

func (t *Table) has(peer RouterID, link LinkID) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, ok := t.peers[LinkKey{Peer: peer, Link: link}]
	return ok
}

func (t *Table) setAnyEnabled(peer RouterID, enabled bool) (Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	keys := t.keysOf(peer)
	if len(keys) == 0 {
		return Change{}, fmt.Errorf("router %s is not an adjacent peer", peer)
	}
	if len(keys) > 1 {
		return Change{}, fmt.Errorf("router %s has parallel links; name the link to change", peer)
	}
	return t.enableLocked(keys[0], enabled), nil
}

// SetLinkEnabled administratively opens or closes one link identity. Closing a
// link does not disturb any parallel session to the same peer.
func (t *Table) SetLinkEnabled(peer RouterID, link LinkID, enabled bool) (Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := LinkKey{Peer: peer, Link: link}
	if _, ok := t.peers[key]; !ok {
		return Change{}, fmt.Errorf("router %s has no link %q", peer, link)
	}
	return t.enableLocked(key, enabled), nil
}

func (t *Table) enableLocked(key LinkKey, enabled bool) Change {
	before := t.peers[key]
	next := before
	next.Enabled = enabled
	if !enabled {
		next.Up = false
		next.Deadline = time.Time{}
	}
	t.peers[key] = next
	return Change{before, next}
}

func (t *Table) SetCost(peer RouterID, cost uint32) (Change, error) {
	if cost == 0 {
		return Change{}, fmt.Errorf("link cost must be positive")
	}
	if t.has(peer, "") {
		return t.SetLinkCost(peer, "", cost)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	keys := t.keysOf(peer)
	if len(keys) == 0 {
		return Change{}, fmt.Errorf("router %s is not an adjacent peer", peer)
	}
	if len(keys) > 1 {
		return Change{}, fmt.Errorf("router %s has parallel links; name the link to change", peer)
	}
	return t.costLocked(keys[0], cost), nil
}

// SetLinkCost changes the directed cost of one link identity.
func (t *Table) SetLinkCost(peer RouterID, link LinkID, cost uint32) (Change, error) {
	if cost == 0 {
		return Change{}, fmt.Errorf("link cost must be positive")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := LinkKey{Peer: peer, Link: link}
	if _, ok := t.peers[key]; !ok {
		return Change{}, fmt.Errorf("router %s has no link %q", peer, link)
	}
	return t.costLocked(key, cost), nil
}

func (t *Table) costLocked(key LinkKey, cost uint32) Change {
	before := t.peers[key]
	next := before
	next.Cost = cost
	t.peers[key] = next
	return Change{before, next}
}

func (t *Table) AdvanceTime(now time.Time) []Change {
	t.mu.Lock()
	defer t.mu.Unlock()
	var changes []Change
	for key, before := range t.peers {
		if !before.Enabled || !before.Up || before.Deadline.After(now) {
			continue
		}
		next := before
		next.Up = false
		next.Deadline = time.Time{}
		t.peers[key] = next
		changes = append(changes, Change{before, next})
	}
	slices.SortFunc(changes, func(a, b Change) int {
		return orderKey(LinkKey{a.After.Peer, a.After.Link}, LinkKey{b.After.Peer, b.After.Link})
	})
	return changes
}

// Link reports the exact session for one link identity.
func (t *Table) Link(peer RouterID, link LinkID) (Session, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	value, ok := t.peers[LinkKey{Peer: peer, Link: link}]
	return value, ok
}

// PeerUp reports whether any link to the peer has a live session.
func (t *Table) PeerUp(peer RouterID) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for key, s := range t.peers {
		if key.Peer == peer && s.Up {
			return true
		}
	}
	return false
}

// PeerSession returns a live session for the peer, used to scope relayed
// messages that are not tied to a single parallel link. When peerScope is set,
// the newest live session is preferred so a reopened parallel link does not
// hand back a stale sibling generation.
func (t *Table) PeerSession(peer RouterID) (Session, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	keys := t.keysOf(peer)
	var best Session
	found := false
	for _, key := range keys {
		s := t.peers[key]
		if !s.Up {
			continue
		}
		if !found || s.Generation > best.Generation ||
			(s.Generation == best.Generation && orderKey(LinkKey{s.Peer, s.Link}, LinkKey{best.Peer, best.Link}) < 0) {
			best, found = s, true
		}
	}
	if found {
		return best, true
	}
	if len(keys) == 0 {
		return Session{}, false
	}
	return t.peers[keys[0]], true
}

// AnyScope reports whether a relayed message stamped for any of the peer's
// sessions belongs to that peer. Relayed advertisements are peer-level, so a
// link reopened with an older greeting must still accept them.
func (t *Table) AnyScope(peer RouterID, stamp func(Session) bool) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for key, s := range t.peers {
		if key.Peer == peer && stamp(s) {
			return true
		}
	}
	return false
}

// Session returns the implicit link session, or the first link for a parallel
// topology. Prefer Link for an identified adjacency.
func (t *Table) Session(peer RouterID) (Session, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	value, ok := t.first(peer)
	return value, ok
}

func (t *Table) Sessions() []Session {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]Session, 0, len(t.peers))
	for _, s := range t.peers {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Session) int {
		return orderKey(LinkKey{a.Peer, a.Link}, LinkKey{b.Peer, b.Link})
	})
	return out
}

// Peers lists configured peers once each, in identity order. When onlyUp is
// set, a peer is included when at least one of its links is live.
func (t *Table) Peers(onlyUp bool) []RouterID {
	t.mu.RLock()
	defer t.mu.RUnlock()
	up := make(map[RouterID]bool)
	seen := make(map[RouterID]bool)
	var out []RouterID
	for key, s := range t.peers {
		if !seen[key.Peer] {
			seen[key.Peer] = true
			out = append(out, key.Peer)
		}
		if s.Up {
			up[key.Peer] = true
		}
	}
	slices.Sort(out)
	if !onlyUp {
		return out
	}
	kept := out[:0]
	for _, id := range out {
		if up[id] {
			kept = append(kept, id)
		}
	}
	return kept
}

// EnabledPeers lists peers with at least one administratively enabled link.
// One peer-level greeting covers every parallel link to it.
func (t *Table) EnabledPeers() []RouterID {
	t.mu.RLock()
	defer t.mu.RUnlock()
	up := make(map[RouterID]bool)
	for key, s := range t.peers {
		if s.Enabled {
			up[key.Peer] = true
		}
	}
	out := make([]RouterID, 0, len(up))
	for id := range up {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}
