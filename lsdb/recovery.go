package lsdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"routequill/neighbor"
)

// RecoveryName is the v2 remaining-lifetime ledger. It complements the v1
// journal: v1 frames stay exactly as written, while this record accounts for
// the downtime that elapsed while the process was stopped.
const RecoveryName = "recovery-v2.json"

// migrationMarkName records that a v2 ledger has already been applied to the
// v1 journal. A marked directory is a normal v2-era directory: the journal has
// advanced since settlement, so the ledger is evidence, not a live binding.
const migrationMarkName = "migrated-v2"

// LifetimeEntry is one origin's explicit v2 remaining-lifetime recovery. The
// downtime settled at reopen has already been deducted once and must never be
// deducted again.
type LifetimeEntry struct {
	Origin      neighbor.RouterID `json:"origin"`
	Version     Version           `json:"version"`
	Digest      string            `json:"digest"`
	ObservedAt  time.Time         `json:"observed_at"`
	ValidForMS  int64             `json:"valid_for_ms"`
	AgeMS       int64             `json:"age_ms"`
	RemainingMS int64             `json:"remaining_ms"`
	DowntimeMS  int64             `json:"downtime_ms"`
	Live        bool              `json:"live"`
	Exhausted   bool              `json:"exhausted"`
}

// RecoveryRecord is the confirmed v2 ledger for one state directory. It binds
// the settled lifetimes to the exact confirmed v1 journal boundary, so a
// delayed old journal can never change an already-settled deduction.
type RecoveryRecord struct {
	Version        int             `json:"version"`
	SettledAt      time.Time       `json:"settled_at"`
	JournalIndex   uint64          `json:"journal_index"`
	ConfirmedBytes int64           `json:"confirmed_bytes"`
	Revision       Revision        `json:"revision"`
	Entries        []LifetimeEntry `json:"entries"`
}

// RecoveryView exposes the settled v2 ledger and the origins that exhausted
// their lifetime during the downtime deduction.
type RecoveryView struct {
	Record    RecoveryRecord      `json:"record"`
	Exhausted []neighbor.RouterID `json:"exhausted"`
}

func recoveryPath(dir string) string { return filepath.Join(dir, RecoveryName) }

func migrationMarkPath(dir string) string { return filepath.Join(dir, migrationMarkName) }

// migrationApplied reports whether the v2 ledger in dir has already been
// settled against the v1 journal.
func migrationApplied(dir string) (bool, error) {
	if _, err := os.Stat(migrationMarkPath(dir)); err == nil {
		return true, nil
	} else if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else {
		return false, err
	}
}

// readRecovery loads a confirmed v2 ledger. A missing file means the v1
// journal has never been migrated and is reported as absent rather than fatal.
func readRecovery(path string) (RecoveryRecord, bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return RecoveryRecord{}, false, nil
	}
	if err != nil {
		return RecoveryRecord{}, false, err
	}
	defer f.Close()
	var rec RecoveryRecord
	if err := neighbor.DecodeJSON(f, 32<<20, &rec); err != nil {
		return RecoveryRecord{}, false, fmt.Errorf("v2 recovery %s: %w", path, err)
	}
	if err := rec.validate(); err != nil {
		return RecoveryRecord{}, false, fmt.Errorf("v2 recovery %s: %w", path, err)
	}
	return rec, true, nil
}

func (r RecoveryRecord) validate() error {
	if r.Version != 2 || r.SettledAt.IsZero() || r.ConfirmedBytes < 0 ||
		(r.JournalIndex == 0) != (r.ConfirmedBytes == 0) {
		return fmt.Errorf("invalid recovery header")
	}
	seen := make(map[neighbor.RouterID]bool, len(r.Entries))
	for i, e := range r.Entries {
		// An exhausted entry is necessarily dead; a live entry must never be
		// marked exhausted. A live origin still holds validFor = age + remaining,
		// while an already expired origin carries a full age and no remaining.
		if !e.Origin.Valid() || !e.Version.Valid() || e.Digest == "" || e.ObservedAt.IsZero() ||
			e.ValidForMS < 1 || e.AgeMS < 0 || e.RemainingMS < 0 || e.DowntimeMS < 0 ||
			seen[e.Origin] || (i > 0 && r.Entries[i-1].Origin >= e.Origin) ||
			(e.Exhausted && e.Live) {
			return fmt.Errorf("invalid lifetime entry at %d", i+1)
		}
		switch {
		case e.Live && e.AgeMS+e.RemainingMS != e.ValidForMS:
			return fmt.Errorf("invalid lifetime entry at %d", i+1)
		case !e.Live && e.RemainingMS != 0:
			return fmt.Errorf("invalid lifetime entry at %d", i+1)
		}
		seen[e.Origin] = true
	}
	return nil
}

// anyDead reports whether the settled ledger contains an origin outside the
// graph. Only then must the replayed view be reprojected; an all-live ledger
// leaves the confirmed v1 view (and its revision number) untouched.
func anyDead(rec RecoveryRecord) bool {
	for _, e := range rec.Entries {
		if !e.Live {
			return true
		}
	}
	return false
}

// settleRecovery deducts the downtime between the last confirmed v1 event and
// settleAt from every origin's remaining lifetime. Origins whose remaining
// lifetime reaches zero leave the graph while their high watermark is kept.
func settleRecovery(db *Database, cp Checkpoint, settleAt time.Time) (RecoveryRecord, []neighbor.RouterID) {
	ids := make([]neighbor.RouterID, 0, len(db.slots))
	for id := range db.slots {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	rec := RecoveryRecord{Version: 2, SettledAt: settleAt, JournalIndex: cp.Index,
		ConfirmedBytes: cp.Confirmed, Entries: make([]LifetimeEntry, 0, len(ids))}
	var exhausted []neighbor.RouterID
	for _, id := range ids {
		s := db.slots[id]
		// A slot's deadline is observed + validFor - age. The process was
		// stopped, so settleAt - observed is the elapsed downtime and is
		// charged against the remaining lifetime exactly once.
		downtimeMS := max(0, settleAt.Sub(s.observed).Milliseconds())
		entry := LifetimeEntry{
			Origin: id, Version: s.ad.Version, Digest: s.digest, ObservedAt: s.observed,
			ValidForMS: s.ad.ValidForMS, DowntimeMS: downtimeMS, Live: s.live,
		}
		if s.live {
			remainingMS := s.deadline().Sub(settleAt).Milliseconds()
			if remainingMS < 0 {
				remainingMS = 0
			}
			entry.RemainingMS = remainingMS
			// The settled age is the consumed part of the advertised lifetime;
			// the pre-existing transport age is already inside the deadline, so
			// it is not added on top of the downtime again.
			entry.AgeMS = s.ad.ValidForMS - remainingMS
			if remainingMS == 0 {
				// The source is out of lifetime: leave the graph and forwarding
				// inputs, but keep the high watermark so old ads cannot return.
				entry.Live = false
				entry.Exhausted = true
				s.live = false
				db.slots[id] = s
				exhausted = append(exhausted, id)
			}
		} else {
			// The origin was already dead before this settlement; its full
			// lifetime has been consumed and no remaining budget survives.
			entry.AgeMS = s.ad.ValidForMS
		}
		rec.Entries = append(rec.Entries, entry)
	}
	return rec, exhausted
}

// migrateLifetime performs the one-time, idempotent v1 -> v2 settlement.
//
// State machine on reopen:
//   - no ledger and no mark: a legacy v1 directory; settle downtime once and
//     publish the ledger plus its confirmation mark atomically.
//   - ledger without mark: a crashed, never-confirmed migration; discard the
//     ledger and recompute from the v1 journal so the downtime is deducted once.
//   - mark present: the migration was confirmed; the journal has since advanced
//     through normal operation, so the ledger is retained as evidence and no
//     deduction or reprojection is repeated.
func (db *Database) migrateLifetime(dir string, cp Checkpoint, now time.Time, hooks JournalHooks) (RecoveryView, error) {
	if now.IsZero() {
		return RecoveryView{}, fmt.Errorf("recovery clock is required")
	}
	path := recoveryPath(dir)
	applied, err := migrationApplied(dir)
	if err != nil {
		return RecoveryView{}, err
	}
	if applied {
		rec, found, err := readRecovery(path)
		if err != nil || !found {
			return RecoveryView{}, fmt.Errorf("v2 migration mark without a valid recovery ledger")
		}
		return RecoveryView{Record: rec, Exhausted: exhaustedOrigins(rec)}, nil
	}
	// A ledger left behind by a crash before the mark was published is
	// unconfirmed: remove it and settle again from the immutable v1 journal.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return RecoveryView{}, err
	}
	rec, exhausted := settleRecovery(db, cp, now)
	if anyDead(rec) {
		// Exhausted origins leave the graph; the watermarks stay in the new view.
		db.view.Store(project(db.slots, db.Snapshot()))
	}
	rec.Revision = db.Snapshot().Revision()
	if hooks.BeforeRecovery != nil {
		if err := hooks.BeforeRecovery(rec); err != nil {
			return RecoveryView{}, err
		}
	}
	if _, err := ReplaceJSON(path, nil, rec); err != nil {
		return RecoveryView{}, err
	}
	// The mark is the publication point. It appears and hits disk only after
	// the ledger is durable, making the whole settlement crash-safe and
	// idempotent: a crash before this point leaves no mark, so the next reopen
	// recomputes the downtime exactly once.
	if err := writeMark(migrationMarkPath(dir)); err != nil {
		return RecoveryView{}, err
	}
	return RecoveryView{Record: rec, Exhausted: exhausted}, nil
}

func writeMark(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString("v2\n"); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func exhaustedOrigins(rec RecoveryRecord) []neighbor.RouterID {
	var out []neighbor.RouterID
	for _, e := range rec.Entries {
		if e.Exhausted {
			out = append(out, e.Origin)
		}
	}
	return out
}

// InspectRecovery reads a confirmed v2 ledger without touching the v1 journal.
func InspectRecovery(dir string) (RecoveryView, error) {
	rec, found, err := readRecovery(recoveryPath(dir))
	if err != nil {
		return RecoveryView{}, err
	}
	if !found {
		return RecoveryView{}, fmt.Errorf("no v2 recovery record in %s", dir)
	}
	return RecoveryView{Record: rec, Exhausted: exhaustedOrigins(rec)}, nil
}
