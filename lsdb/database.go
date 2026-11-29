package lsdb

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"routequill/neighbor"
)

type Disposition string

const (
	Accepted  Disposition = "accepted"
	Duplicate Disposition = "duplicate"
	Stale     Disposition = "stale"
	Conflict  Disposition = "conflict"
	Expired   Disposition = "expired"
)

type Receipt struct {
	Disposition Disposition         `json:"disposition"`
	Origin      neighbor.RouterID   `json:"origin,omitempty"`
	Version     Version             `json:"version"`
	Revision    Revision            `json:"revision"`
	Removed     []neighbor.RouterID `json:"expired,omitempty"`
	Warning     string              `json:"warning,omitempty"`
}

type eventKind string

const (
	apply  eventKind = "apply"
	expire eventKind = "expire"
)

type event struct {
	Kind     eventKind           `json:"kind"`
	At       time.Time           `json:"observed_at"`
	Envelope *Envelope           `json:"envelope,omitempty"`
	Expired  []neighbor.RouterID `json:"expired,omitempty"`
}

type Database struct {
	mu      sync.Mutex
	slots   map[neighbor.RouterID]slot
	view    atomic.Pointer[GraphView]
	journal *journal
}

func New() *Database {
	db := &Database{slots: make(map[neighbor.RouterID]slot)}
	db.view.Store(project(db.slots, nil))
	return db
}

func (db *Database) Snapshot() *GraphView { return db.view.Load() }

func (db *Database) Watermark(origin neighbor.RouterID) (Watermark, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	s, ok := db.slots[origin]
	if !ok {
		return Watermark{}, false
	}
	return Watermark{Origin: origin, Version: s.ad.Version, Digest: s.digest, Live: s.live}, true
}

func (db *Database) Advertisements(now time.Time) []Envelope {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]Envelope, 0, len(db.slots))
	for _, s := range db.slots {
		if e, ok := s.envelope(now); ok {
			out = append(out, e)
		}
	}
	sortEnvelopes(out)
	return out
}

// RepairSet materializes only the advertisements the receiver of an inventory
// is missing or behind on. The version decision and the content handed back are
// taken from the same locked database view, so an update that lands while a
// repair is being prepared can never pair one version's watermark with another
// version's body. Origins the peer already holds at an equal or higher
// watermark produce nothing, and expired content is never resurrected.
func (db *Database) RepairSet(peer []Watermark, now time.Time) []Envelope {
	db.mu.Lock()
	defer db.mu.Unlock()
	known := make(map[neighbor.RouterID]Version, len(peer))
	for _, w := range peer {
		known[w.Origin] = w.Version
	}
	out := make([]Envelope, 0)
	for origin, s := range db.slots {
		if held, ok := known[origin]; ok && s.ad.Version.Compare(held) <= 0 {
			continue
		}
		if e, ok := s.envelope(now); ok {
			out = append(out, e)
		}
	}
	sortEnvelopes(out)
	return out
}

func sortEnvelopes(out []Envelope) {
	slices.SortFunc(out, func(a, b Envelope) int {
		switch {
		case a.Advertisement.Origin < b.Advertisement.Origin:
			return -1
		case a.Advertisement.Origin > b.Advertisement.Origin:
			return 1
		default:
			return 0
		}
	})
}

func (db *Database) ApplyOrigin(input Envelope, now time.Time) (Receipt, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if now.IsZero() {
		return Receipt{}, fmt.Errorf("observation time is required")
	}
	a, err := normalize(input.Advertisement)
	if err != nil {
		return Receipt{}, err
	}
	rec := Receipt{Origin: a.Origin, Version: a.Version, Revision: db.Snapshot().Revision()}
	if input.AgeMS < 0 {
		return rec, fmt.Errorf("negative advertisement age")
	}
	if input.AgeMS >= a.ValidForMS {
		rec.Disposition = Expired
		return rec, nil
	}
	digest := fingerprint(a)
	if current, ok := db.slots[a.Origin]; ok {
		switch {
		case a.Version.Compare(current.ad.Version) < 0:
			rec.Disposition = Stale
			return rec, nil
		case a.Version == current.ad.Version && digest == current.digest:
			rec.Disposition = Duplicate
			return rec, nil
		case a.Version == current.ad.Version:
			rec.Disposition = Conflict
			return rec, nil
		}
	}
	input.Advertisement = a
	e := event{Kind: apply, At: now, Envelope: &input}
	next, err := preview(db.slots, e)
	if err != nil {
		return rec, err
	}
	rec.Disposition = Accepted
	return db.commit(e, next, rec)
}

func (db *Database) Expire(now time.Time) (Receipt, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	ids := expiring(db.slots, now)
	if len(ids) == 0 {
		return Receipt{Revision: db.Snapshot().Revision()}, nil
	}
	e := event{Kind: expire, At: now, Expired: ids}
	next, err := preview(db.slots, e)
	if err != nil {
		return Receipt{}, err
	}
	return db.commit(e, next, Receipt{Disposition: Expired, Removed: slices.Clone(ids)})
}

func expiring(current map[neighbor.RouterID]slot, now time.Time) []neighbor.RouterID {
	var ids []neighbor.RouterID
	for id, s := range current {
		if s.live && !s.deadline().After(now) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func preview(old map[neighbor.RouterID]slot, e event) (map[neighbor.RouterID]slot, error) {
	if e.At.IsZero() {
		return nil, fmt.Errorf("zero event clock")
	}
	switch e.Kind {
	case apply:
		if e.Envelope == nil || len(e.Expired) != 0 {
			return nil, fmt.Errorf("invalid apply event")
		}
		a, err := normalize(e.Envelope.Advertisement)
		if err != nil {
			return nil, err
		}
		age := e.Envelope.AgeMS
		if age < 0 || age >= a.ValidForMS {
			return nil, fmt.Errorf("invalid accepted age")
		}
		previous, found := old[a.Origin]
		if (found && a.Version.Compare(previous.ad.Version) <= 0) ||
			(!found && len(old) >= neighbor.MaxRouters) {
			return nil, fmt.Errorf("invalid accepted origin revision")
		}
		next := maps.Clone(old)
		next[a.Origin] = slot{ad: a, digest: fingerprint(a), observed: e.At, age: time.Duration(age) * time.Millisecond, live: !a.Withdraw}
		return next, nil
	case expire:
		if e.Envelope != nil || len(e.Expired) == 0 || !slices.Equal(e.Expired, expiring(old, e.At)) {
			return nil, fmt.Errorf("invalid expiration set")
		}
		next := maps.Clone(old)
		for _, id := range e.Expired {
			s := next[id]
			// Keep the last accepted version even though the adjacency and prefixes disappear.
			s.live = false
			next[id] = s
		}
		return next, nil
	default:
		return nil, fmt.Errorf("invalid event kind %q", e.Kind)
	}
}

func (db *Database) commit(e event, next map[neighbor.RouterID]slot, rec Receipt) (Receipt, error) {
	g := project(next, db.Snapshot())
	if db.journal != nil {
		published, err := db.journal.append(e, g)
		if !published {
			return Receipt{}, err
		}
		if err != nil {
			rec.Warning = err.Error()
		}
	}
	db.slots = next
	db.view.Store(g)
	rec.Revision = g.Revision()
	return rec, nil
}

func (db *Database) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.journal == nil {
		return nil
	}
	return db.journal.file.Close()
}
