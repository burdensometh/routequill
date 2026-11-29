package lsdb

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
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

// ErrBatchConflict reports a reused batch identity with different contents.
// The original batch stays confirmed and is never rewritten.
var ErrBatchConflict = errors.New("batch identity already confirmed with different contents")

type Receipt struct {
	Disposition Disposition         `json:"disposition"`
	Origin      neighbor.RouterID   `json:"origin,omitempty"`
	Version     Version             `json:"version"`
	Revision    Revision            `json:"revision"`
	Removed     []neighbor.RouterID `json:"expired,omitempty"`
	Warning     string              `json:"warning,omitempty"`
}

// BatchReceipt describes one durable batch confirmation. Resubmitting an
// already confirmed identity with identical contents reports Duplicate and
// AlreadyConfirmed without moving the index or writing another record.
type BatchReceipt struct {
	Batch            string      `json:"batch_id"`
	Digest           string      `json:"sha256"`
	Disposition      Disposition `json:"disposition"`
	AlreadyConfirmed bool        `json:"already_confirmed,omitempty"`
	From             uint64      `json:"from_index,omitempty"`
	Through          uint64      `json:"through_index,omitempty"`
	Count            int         `json:"events"`
	Revision         Revision    `json:"revision"`
	Warning          string      `json:"warning,omitempty"`
}

// EventKind names a durable source operation.
type EventKind string

const (
	EventApply  EventKind = "apply"
	EventExpire EventKind = "expire"
)

// Event is one immutable source-journal entry. Its serialized shape is part of
// the on-disk identity and must stay stable.
type Event struct {
	Kind     EventKind           `json:"kind"`
	At       time.Time           `json:"observed_at"`
	Envelope *Envelope           `json:"envelope,omitempty"`
	Expired  []neighbor.RouterID `json:"expired,omitempty"`
}

const (
	apply  = EventApply
	expire = EventExpire
)

// MaxBatchEvents bounds one durable batch record and one audit range.
const MaxBatchEvents = 1024

// maxBatchIDBytes bounds the printable identity carried by a v2 frame.
const maxBatchIDBytes = 128

// Batch groups events that become durable together. An empty ID receives a
// deterministic content-derived identity, so an identical retry still matches.
// Explicit is set for operator-supplied batches; an implicit single event keeps
// the frozen v1 record shape on disk.
type Batch struct {
	ID       string    `json:"batch_id"`
	At       time.Time `json:"observed_at"`
	Events   []Event   `json:"events"`
	Explicit bool      `json:"-"`
}

type Database struct {
	mu      sync.Mutex
	slots   map[neighbor.RouterID]slot
	batches map[string]string // confirmed batch identity -> contents digest
	index   uint64            // last confirmed event index
	view    atomic.Pointer[GraphView]
	journal *journal
	// journalVersion is the highest record format seen in the confirmed prefix.
	journalVersion int
}

func New() *Database {
	db := &Database{slots: make(map[neighbor.RouterID]slot), batches: make(map[string]string)}
	db.view.Store(project(db.slots, nil))
	return db
}

func (db *Database) Snapshot() *GraphView { return db.view.Load() }

// Index reports the last confirmed event index.
func (db *Database) Index() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.index
}

func (db *Database) Watermark(origin neighbor.RouterID) (Watermark, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	s, ok := db.slots[origin]
	if !ok {
		return Watermark{}, false
	}
	return Watermark{Origin: origin, Version: s.ad.Version, Digest: s.digest, Live: s.live}, true
}

// BatchMark reports whether a batch identity is part of confirmed state and
// which contents digest it confirmed.
func (db *Database) BatchMark(id string) (string, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	digest, ok := db.batches[id]
	return digest, ok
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
	return out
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
	e := Event{Kind: apply, At: now, Envelope: &input}
	if _, err := preview(db.slots, e); err != nil {
		return rec, err
	}
	rec.Disposition = Accepted
	batch, err := soloBatch(e)
	if err != nil {
		return rec, err
	}
	if _, err := db.commitLocked(batch); err != nil {
		return Receipt{}, err
	}
	rec.Revision = db.Snapshot().Revision()
	return rec, nil
}

func (db *Database) Expire(now time.Time) (Receipt, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	ids := expiring(db.slots, now)
	if len(ids) == 0 {
		return Receipt{Revision: db.Snapshot().Revision()}, nil
	}
	e := Event{Kind: expire, At: now, Expired: ids}
	if _, err := preview(db.slots, e); err != nil {
		return Receipt{}, err
	}
	batch, err := soloBatch(e)
	if err != nil {
		return Receipt{}, err
	}
	rec, err := db.commitLocked(batch)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{Disposition: Expired, Removed: slices.Clone(ids),
		Revision: rec.Revision, Warning: rec.Warning}, nil
}

// ApplyBatch confirms every event in one durable record or none of them. The
// batch identity makes retries idempotent. A zero per-event clock falls back
// to the batch clock.
func (db *Database) ApplyBatch(batch Batch) (BatchReceipt, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	batch.Explicit = true
	events := make([]Event, len(batch.Events))
	for i, e := range batch.Events {
		if e.At.IsZero() {
			e.At = batch.At
		}
		norm, err := normalizeEvent(e)
		if err != nil {
			return BatchReceipt{}, fmt.Errorf("batch event %d: %w", i+1, err)
		}
		events[i] = norm
	}
	return db.applyBatchLocked(batch.ID, events, true)
}

// ApplyEvents is the slice-shaped form of ApplyBatch.
func (db *Database) ApplyEvents(id string, at time.Time, events []Event) (BatchReceipt, error) {
	return db.ApplyBatch(Batch{ID: id, At: at, Events: events})
}

// CommitBatch is an alias for callers that describe the operation as a commit.
func (db *Database) CommitBatch(batch Batch) (BatchReceipt, error) { return db.ApplyBatch(batch) }

func (db *Database) applyBatchLocked(id string, events []Event, explicit bool) (BatchReceipt, error) {
	if len(events) == 0 {
		return BatchReceipt{}, fmt.Errorf("batch requires at least one event")
	}
	if len(events) > MaxBatchEvents {
		return BatchReceipt{}, fmt.Errorf("batch has %d events, limit %d", len(events), MaxBatchEvents)
	}
	if id == "" {
		id = "batch-" + fingerprint(events)
	}
	if err := validateBatchID(id); err != nil {
		return BatchReceipt{}, err
	}
	digest := batchDigest(id, events)
	if previous, ok := db.batches[id]; ok {
		if previous != digest {
			return BatchReceipt{}, fmt.Errorf("%w: %s", ErrBatchConflict, id)
		}
		return BatchReceipt{Batch: id, Digest: digest, Disposition: Duplicate, AlreadyConfirmed: true,
			Count: len(events), Revision: db.Snapshot().Revision()}, nil
	}
	if _, _, err := projectBatch(db.slots, db.Snapshot(), events); err != nil {
		return BatchReceipt{}, err
	}
	return db.commitLocked(Batch{ID: id, Events: events, Explicit: explicit})
}

// soloBatch wraps an implicit single-event operation. Its identity is
// content-derived, and it is not Explicit, so it keeps the frozen v1 record
// shape on disk while still tracking its identity in memory.
func soloBatch(e Event) (Batch, error) {
	norm, err := normalizeEvent(e)
	if err != nil {
		return Batch{}, err
	}
	return Batch{ID: "solo-" + fingerprint(norm), Events: []Event{norm}}, nil
}

func normalizeEvent(e Event) (Event, error) {
	if e.At.IsZero() {
		return Event{}, fmt.Errorf("zero event clock")
	}
	switch e.Kind {
	case apply:
		if e.Envelope == nil || len(e.Expired) != 0 {
			return Event{}, fmt.Errorf("invalid apply event")
		}
		a, err := normalize(e.Envelope.Advertisement)
		if err != nil {
			return Event{}, err
		}
		env := *e.Envelope
		env.Advertisement = a
		return Event{Kind: apply, At: e.At, Envelope: &env}, nil
	case expire:
		if e.Envelope != nil || len(e.Expired) == 0 {
			return Event{}, fmt.Errorf("invalid expire event")
		}
		return Event{Kind: expire, At: e.At, Expired: slices.Clone(e.Expired)}, nil
	default:
		return Event{}, fmt.Errorf("invalid event kind %q", e.Kind)
	}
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

func preview(old map[neighbor.RouterID]slot, e Event) (map[neighbor.RouterID]slot, error) {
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

// projectBatch applies every member to a private copy and returns the final
// slots and view. Intermediate views are never published, so a reader cannot
// observe a partly applied batch.
func projectBatch(slots map[neighbor.RouterID]slot, view *GraphView, events []Event) (map[neighbor.RouterID]slot, *GraphView, error) {
	cur := slots
	for i, e := range events {
		applied, err := preview(cur, e)
		if err != nil {
			return nil, nil, fmt.Errorf("batch event %d: %w", i+1, err)
		}
		view = project(applied, view)
		cur = applied
	}
	return cur, view, nil
}

func (db *Database) commitLocked(batch Batch) (BatchReceipt, error) {
	// Project each member in order so the resulting revision matches replay
	// exactly. Only the final view is published.
	cur, g, err := projectBatch(db.slots, db.Snapshot(), batch.Events)
	if err != nil {
		return BatchReceipt{}, err
	}
	digest := batchDigest(batch.ID, batch.Events)
	rec := BatchReceipt{Batch: batch.ID, Digest: digest, Disposition: Accepted, Count: len(batch.Events)}
	from := db.index + 1
	through := from + uint64(len(batch.Events)) - 1
	if db.journal != nil {
		var published bool
		if len(batch.Events) == 1 && !batch.Explicit {
			published, err = db.journal.appendSolo(from, batch.Events[0], g)
		} else {
			published, err = db.journal.appendBatch(from, batch, g)
		}
		if !published {
			return BatchReceipt{}, err
		}
		if err != nil {
			rec.Warning = err.Error()
		}
	}
	db.slots = cur
	db.index = through
	db.view.Store(g)
	// Only explicit batches are addressable by identity after a restart; an
	// implicit solo record is never resubmitted and is not replayed into the
	// mark set, so recording it here would make the two views disagree.
	if batch.Explicit {
		db.batches[batch.ID] = digest
	}
	rec.From, rec.Through = from, through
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

func validateBatchID(id string) error {
	if id == "" || len(id) > maxBatchIDBytes {
		return fmt.Errorf("batch identity must be 1–%d bytes", maxBatchIDBytes)
	}
	if strings.TrimSpace(id) != id {
		return fmt.Errorf("batch identity has surrounding whitespace")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') &&
			c != '_' && c != '-' && c != '.' && c != ':' {
			return fmt.Errorf("batch identity contains an unsupported byte")
		}
	}
	return nil
}

// batchDigest binds an identity to the ordered contents of a v2 record.
func batchDigest(id string, events []Event) string {
	return fingerprint(struct {
		Batch  string  `json:"batch_id"`
		Events []Event `json:"events"`
	}{id, events})
}
