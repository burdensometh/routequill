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
	Paused        bool      `json:"paused,omitempty"`
	Up            bool      `json:"up"`
	Retained      bool      `json:"retained,omitempty"`
	RetainUntil   time.Time `json:"retain_until,omitempty"`
	Generation    uint64    `json:"generation"`
	Incarnation   uint64    `json:"peer_incarnation"`
	Sequence      uint64    `json:"peer_sequence"`
	FirstSequence uint64    `json:"first_greeting_sequence"`
	Deadline      time.Time `json:"deadline,omitempty"`
}

// InRetention reports whether an established adjacency is being kept alive for
// a planned reconnect while its peer's greetings are paused. The graph still
// carries the edge, so existing paths remain in service.
func (s Session) InRetention() bool { return s.Up && s.Retained }

type Change struct {
	Before Session
	After  Session
}

func (c Change) GraphChanged() bool {
	return c.Before.Up != c.After.Up || (c.After.Up && c.Before.Cost != c.After.Cost)
}

// RetentionChanged reports a transition into or out of the retained state.
func (c Change) RetentionChanged() bool {
	return c.Before.Retained != c.After.Retained
}

type Table struct {
	mu        sync.RWMutex
	hold      time.Duration
	retention time.Duration
	peers     map[RouterID]Session
}

// New builds a neighbor table. An optional retention duration keeps an
// already-established adjacency usable for that long after its hold timer
// lapses, giving a planned reconnect time to reconfirm the session.
func New(costs map[RouterID]uint32, hold time.Duration, retention ...time.Duration) *Table {
	keep := time.Duration(0)
	if len(retention) > 0 && retention[0] > 0 {
		keep = retention[0]
	}
	t := &Table{hold: hold, retention: keep, peers: make(map[RouterID]Session, len(costs))}
	for peer, cost := range costs {
		t.peers[peer] = Session{Peer: peer, Cost: cost, Enabled: true}
	}
	return t
}

// SetRetention updates the planned-reconnect retention period. Zero disables
// retention for adjacencies that lapse from now on.
func (t *Table) SetRetention(retention time.Duration) {
	t.mu.Lock()
	t.retention = max(0, retention)
	t.mu.Unlock()
}

// Retention reports the configured planned-reconnect retention period.
func (t *Table) Retention() time.Duration {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.retention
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
	// A timely reconnect clears the retained state without starting a new
	// session: only a real lapse, a new incarnation or a disabled link resets
	// the generation. Retained adjacency never went down, so it keeps its
	// original first greeting.
	if !before.Up || h.Incarnation != before.Incarnation || (!before.Retained && !before.Deadline.After(now)) {
		next.Generation++
		next.FirstSequence = h.Sequence
	}
	next.Up = true
	next.Retained = false
	next.RetainUntil = time.Time{}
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
		next.Retained = false
		next.RetainUntil = time.Time{}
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

// AcceptsGreetings reports whether an inbound greeting may refresh this
// session. Pausing suppresses the peer's greetings locally: we stop treating
// the peer as heard from, so the established session ages into retention while
// we keep sending our own greetings and link-state traffic keeps flowing. The
// peer stays healthy and keeps advertising the adjacency, so installed paths
// remain in service for the whole retention window. Pausing never changes
// whether the link is enabled.
func (t *Table) AcceptsGreetings(peer Session) bool {
	return peer.Enabled && !peer.Paused
}

// SetPaused controls whether inbound greetings from a configured peer refresh
// this session. It never changes whether the link is enabled, so resuming
// greetings cannot revive a link that an explicit down still disables.
func (t *Table) SetPaused(peer RouterID, paused bool) (Change, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	before, ok := t.peers[peer]
	if !ok {
		return Change{}, fmt.Errorf("router %s is not an adjacent peer", peer)
	}
	next := before
	next.Paused = paused
	t.peers[peer] = next
	return Change{before, next}, nil
}

// BreakRetention ends a retained session immediately, using a confirmed
// explicit break rather than waiting for the retention deadline. It reports
// false when the peer was not retaining, leaving ordinary lapse handling alone.
func (t *Table) BreakRetention(peer RouterID) (Change, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	before, ok := t.peers[peer]
	if !ok || !before.InRetention() {
		return Change{}, false
	}
	next := before
	next.Retained = false
	next.RetainUntil = time.Time{}
	next.Up = false
	next.Deadline = time.Time{}
	t.peers[peer] = next
	return Change{before, next}, true
}

// AdvanceTime lapses hold timers. If a planned-reconnect retention period is
// configured, an established adjacency that misses its hold deadline first
// enters a retained state that keeps the edge in service until the retention
// deadline passes without a fresh greeting; otherwise the session goes down.
// A link that is explicitly disabled or withdrawn never enters retention.
func (t *Table) AdvanceTime(now time.Time) []Change {
	t.mu.Lock()
	defer t.mu.Unlock()
	var changes []Change
	for id, before := range t.peers {
		if !before.Up {
			continue
		}
		next := before
		switch {
		case before.Retained:
			if before.RetainUntil.After(now) {
				continue
			}
			next.Retained = false
			next.RetainUntil = time.Time{}
			next.Up = false
			next.Deadline = time.Time{}
		case !before.Deadline.After(now):
			if t.retention <= 0 {
				next.Up = false
				next.Deadline = time.Time{}
			} else {
				next.RetainUntil = before.Deadline.Add(t.retention)
				next.Retained = true
				next.Deadline = time.Time{}
				if !next.RetainUntil.After(now) {
					next.Retained = false
					next.RetainUntil = time.Time{}
					next.Up = false
				}
			}
		default:
			continue
		}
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
