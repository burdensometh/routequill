package lsdb

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"routequill/neighbor"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

// openAt opens a journal with an explicit recovery clock. When the clock is
// nil the v1 journal is opened without any v2 settlement.
func openAt(t *testing.T, dir string, clock func() time.Time, hooks JournalHooks) *Database {
	t.Helper()
	opts := OpenOptions{Hooks: hooks}
	if clock != nil {
		opts.Clock = clock
	}
	db, err := OpenWith(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestV2RecoveryDeductsDowntimeFromRemainingLifetime(t *testing.T) {
	now := time.Unix(1000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1, Adjacency{"B", 3})
	e.Advertisement.ValidForMS = 10_000
	receive(t, db, e, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// The process was down for four seconds. Four seconds of remaining life
	// must be charged against the origin, while it stays live.
	reopen := now.Add(4 * time.Second)
	db = openAt(t, dir, fixedClock{reopen}.Now, JournalHooks{})
	view, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Record.Entries) != 1 {
		t.Fatalf("expected one settled entry, got %+v", view.Record.Entries)
	}
	entry := view.Record.Entries[0]
	if entry.Origin != "A" || !entry.Live || entry.Exhausted ||
		entry.DowntimeMS != 4000 || entry.RemainingMS != 6000 || entry.AgeMS != 4000 {
		t.Fatalf("unexpected settled lifetime: %+v", entry)
	}
	if !db.Snapshot().Has("A") {
		t.Fatal("live origin left the graph after a partial deduction")
	}
	mark, ok := db.Watermark("A")
	if !ok || !mark.Live {
		t.Fatalf("watermark lost: %+v %v", mark, ok)
	}
}

func TestV2RecoveryExhaustedOriginLeavesGraphButKeepsWatermark(t *testing.T) {
	now := time.Unix(2000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	a := testEnvelope("A", 1, Adjacency{"B", 3})
	a.Advertisement.ValidForMS = 10_000
	b := testEnvelope("B", 1, Adjacency{"A", 9})
	b.Advertisement.ValidForMS = 10_000
	receive(t, db, a, now, Accepted)
	receive(t, db, b, now, Accepted)
	if len(db.Snapshot().Edges()) != 2 {
		t.Fatal("test setup did not form the reciprocal edge")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Past both deadlines: both origins exhaust and leave the graph.
	db = openAt(t, dir, fixedClock{now.Add(11 * time.Second)}.Now, JournalHooks{})
	if nodes := db.Snapshot().Nodes(); len(nodes) != 0 {
		t.Fatalf("exhausted origins stayed in the graph: %v", nodes)
	}
	if edges := db.Snapshot().Edges(); len(edges) != 0 {
		t.Fatalf("exhausted origins kept edges: %+v", edges)
	}
	marks := db.Snapshot().Watermarks()
	if len(marks) != 2 {
		t.Fatalf("high watermarks must be retained, got %+v", marks)
	}
	for _, w := range marks {
		if w.Live {
			t.Fatalf("exhausted watermark still reports live: %+v", w)
		}
	}
	view, err := InspectRecovery(dir)
	if err != nil || len(view.Exhausted) != 2 {
		t.Fatalf("exhausted set: %+v %v", view, err)
	}
}

func TestV2RecoveryIsIdempotentAcrossReopens(t *testing.T) {
	now := time.Unix(3000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1)
	e.Advertisement.ValidForMS = 10_000
	receive(t, db, e, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	firstSettle := now.Add(3 * time.Second)
	db = openAt(t, dir, fixedClock{firstSettle}.Now, JournalHooks{})
	first, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	if first.Record.Entries[0].RemainingMS != 7000 || !first.Record.SettledAt.Equal(firstSettle) {
		t.Fatalf("first settlement wrong: %+v", first.Record.Entries[0])
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening much later must reuse the confirmed ledger instead of charging
	// the settled three seconds a second time.
	db = openAt(t, dir, fixedClock{firstSettle.Add(100 * time.Second)}.Now, JournalHooks{})
	second, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.Record, second.Record) {
		t.Fatalf("reopen resettled the ledger:\n%+v\n%+v", first.Record, second.Record)
	}
	entry := second.Record.Entries[0]
	if entry.DowntimeMS != 3000 || entry.RemainingMS != 7000 {
		t.Fatalf("already-settled downtime was deducted again: %+v", entry)
	}
}

func TestV2RecoveryCrashBeforeConfirmationDoesNotDoubleDeduct(t *testing.T) {
	now := time.Unix(4000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1)
	e.Advertisement.ValidForMS = 10_000
	receive(t, db, e, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	settle := now.Add(2 * time.Second)
	// The first migration attempt fails after the in-memory settlement but
	// before the v2 ledger is confirmed, so no mark becomes visible.
	if _, err := OpenWith(dir, OpenOptions{Clock: fixedClock{settle}.Now, Hooks: JournalHooks{
		BeforeRecovery: func(RecoveryRecord) error { return os.ErrPermission },
	}}); err == nil {
		t.Fatal("expected the controlled recovery failure")
	}
	if _, err := os.Stat(filepath.Join(dir, migrationMarkName)); !os.IsNotExist(err) {
		t.Fatalf("migration mark must not be visible after a failed settlement, stat err=%v", err)
	}
	// A later successful reopen computes the deduction once from the v1 journal.
	db = openAt(t, dir, fixedClock{settle.Add(5 * time.Second)}.Now, JournalHooks{})
	view, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	entry := view.Record.Entries[0]
	if entry.DowntimeMS != 7000 || entry.RemainingMS != 3000 {
		t.Fatalf("crashed settlement leaked into the confirmed ledger: %+v", entry)
	}
}

func TestV2RecoveryMarkMakesLaterJournalGrowthCompatible(t *testing.T) {
	now := time.Unix(5000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1)
	receive(t, db, e, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(dir, OpenOptions{Clock: fixedClock{now.Add(time.Second)}.Now}); err != nil {
		t.Fatal(err)
	}

	// Append a confirmed event after the migration was marked. Reopen must treat
	// the ledger as historical evidence rather than a binding to revalidate.
	db = openAt(t, dir, nil, JournalHooks{})
	e.Advertisement.Version.Sequence++
	receive(t, db, e, now.Add(2*time.Second), Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(dir, OpenOptions{Clock: fixedClock{now.Add(3 * time.Second)}.Now}); err != nil {
		t.Fatalf("marked migration rejected normal journal growth: %v", err)
	}
}

func TestV2RecoveryKeepsV1JournalAndSamplesReadable(t *testing.T) {
	now := time.Unix(6000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1, Adjacency{"B", 3})
	receive(t, db, e, now, Accepted)
	journalBytes, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(dir, OpenOptions{Clock: fixedClock{now.Add(time.Second)}.Now}); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(journalBytes, after) {
		t.Fatal("v2 migration rewrote the immutable v1 journal")
	}
	replayed, cp, err := ReplayV1(bytes.NewReader(after))
	if err != nil || cp.Index != 1 || !replayed.Snapshot().Has("A") {
		t.Fatalf("v1 journal no longer replays: %+v %v", cp, err)
	}
}

func TestV2RecoveryOrphanLedgerWithoutMarkIsRecomputed(t *testing.T) {
	now := time.Unix(4500, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	e := testEnvelope("A", 1)
	e.Advertisement.ValidForMS = 10_000
	receive(t, db, e, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// A ledger exists without its confirmation mark, e.g. a crash after the
	// ledger write but before the mark publication. It must be discarded and
	// the downtime recomputed once from the v1 journal.
	orphan := RecoveryRecord{Version: 2, SettledAt: now.Add(time.Second), JournalIndex: 1,
		ConfirmedBytes: 1, Entries: []LifetimeEntry{{
			Origin: "A", Version: Version{Incarnation: 1, Sequence: 1}, Digest: "x",
			ObservedAt: now, ValidForMS: 10_000, AgeMS: 1, RemainingMS: 9999, DowntimeMS: 1, Live: true,
		}}}
	if _, err := ReplaceJSON(filepath.Join(dir, RecoveryName), nil, orphan); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, migrationMarkName)); !os.IsNotExist(err) {
		t.Fatal("test setup must not contain a migration mark")
	}
	reopened := openAt(t, dir, fixedClock{now.Add(3 * time.Second)}.Now, JournalHooks{})
	if !reopened.Snapshot().Has("A") {
		t.Fatal("recomputed settlement dropped a live origin")
	}
	view, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	entry := view.Record.Entries[0]
	if entry.DowntimeMS != 3000 || entry.RemainingMS != 7000 || entry.Digest == "x" {
		t.Fatalf("orphan ledger was not recomputed: %+v", entry)
	}
	if applied, err := migrationApplied(dir); err != nil || !applied {
		t.Fatalf("mark not published after recompute: applied=%v err=%v", applied, err)
	}
}

func TestV2RecoveryWithoutClockLeavesV1Only(t *testing.T) {
	now := time.Unix(7000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	receive(t, db, testEnvelope("A", 1), now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Plain Open (no recovery clock) must not invent a v2 ledger.
	db = openAt(t, dir, nil, JournalHooks{})
	if _, err := os.Stat(filepath.Join(dir, RecoveryName)); !os.IsNotExist(err) {
		t.Fatalf("v2 ledger appeared without a recovery clock, stat err=%v", err)
	}
	if !db.Snapshot().Has("A") {
		t.Fatal("v1-only open changed the graph")
	}
}

func TestV2RecoveryMixedLifetimeAndReExpiry(t *testing.T) {
	now := time.Unix(8000, 0)
	dir := t.TempDir()
	db := openAt(t, dir, nil, JournalHooks{})
	short := testEnvelope("A", 1)
	short.Advertisement.ValidForMS = 2_000
	long := testEnvelope("B", 1)
	long.Advertisement.ValidForMS = 10_000
	receive(t, db, short, now, Accepted)
	receive(t, db, long, now, Accepted)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openAt(t, dir, fixedClock{now.Add(5 * time.Second)}.Now, JournalHooks{})
	view, err := InspectRecovery(dir)
	if err != nil {
		t.Fatal(err)
	}
	entries := map[neighbor.RouterID]LifetimeEntry{}
	for _, e := range view.Record.Entries {
		entries[e.Origin] = e
	}
	if entries["A"].RemainingMS != 0 || !entries["A"].Exhausted || entries["A"].Live {
		t.Fatalf("short origin should be exhausted: %+v", entries["A"])
	}
	if entries["B"].RemainingMS != 5000 || entries["B"].Exhausted || !entries["B"].Live {
		t.Fatalf("long origin should survive: %+v", entries["B"])
	}
	if db.Snapshot().Has("A") || !db.Snapshot().Has("B") {
		t.Fatalf("unexpected graph nodes: %v", db.Snapshot().Nodes())
	}
	// Expiring after reopen must not touch the settled ledger and must keep
	// both high watermarks.
	if _, err := db.Expire(now.Add(11 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if db.Snapshot().Has("B") {
		t.Fatal("B did not expire through the normal v1 expiry path")
	}
	if marks := db.Snapshot().Watermarks(); len(marks) != 2 {
		t.Fatalf("watermarks lost after expiry: %+v", marks)
	}
}
