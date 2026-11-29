package lsdb

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"routequill/neighbor"
)

// v1Frame is the frozen v1 record shape, reproduced here so tests can build a
// genuine v1 log without going through the current writer.
type v1Frame struct {
	Version int    `json:"version"`
	Index   uint64 `json:"index"`
	Event   Event  `json:"event"`
	Digest  string `json:"sha256"`
}

func v1Bytes(t *testing.T, events []Event) []byte {
	t.Helper()
	var buf bytes.Buffer
	for i, e := range events {
		norm, err := normalizeEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(v1Frame{Version: 1, Index: uint64(i + 1), Event: norm, Digest: fingerprint(norm)})
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

// writeV1State lays down an old-format journal and checkpoint as a stopped v1
// node would have left them. A nonempty tail is appended beyond the confirmed
// watermark to model interrupted v1 work.
func writeV1State(t *testing.T, dir string, events []Event, tail []byte) Checkpoint {
	t.Helper()
	b := v1Bytes(t, events)
	_, cp, err := ReplayV1(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	cp.Version = 1
	if err := os.WriteFile(filepath.Join(dir, JournalName), append(bytes.Clone(b), tail...), 0600); err != nil {
		t.Fatal(err)
	}
	if err := writeCheckpointFile(t, filepath.Join(dir, CheckpointName), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func writeCheckpointFile(t *testing.T, path string, cp Checkpoint) error {
	t.Helper()
	b, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0600)
}

func originEvent(id neighbor.RouterID, seq uint64, at time.Time) Event {
	return Event{Kind: EventApply, At: at, Envelope: &Envelope{Advertisement: Advertisement{
		Origin: id, Version: Version{Incarnation: 1, Sequence: seq}, ValidForMS: 3_600_000,
		Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}},
	}}}
}

func TestV1ConfirmedPrefixSurvivesUpgradeAtSameByteWatermark(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(400, 0).UTC()
	events := []Event{
		originEvent("A", 1, at),
		originEvent("B", 1, at.Add(time.Millisecond)),
	}
	// The v1 tail beyond the confirmed watermark must be discarded, not imported.
	tail := v1Bytes(t, []Event{originEvent("C", 1, at)})[:40]
	cp := writeV1State(t, dir, events, tail)
	oldBytes, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}

	db, err := Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	if got := db.Index(); got != cp.Index {
		t.Fatalf("imported index %d, want %d", got, cp.Index)
	}
	if db.Snapshot().Revision() != cp.Revision {
		t.Fatalf("imported revision %+v, want %+v", db.Snapshot().Revision(), cp.Revision)
	}
	if len(db.Snapshot().Watermarks()) != 2 {
		t.Fatalf("imported watermarks %+v", db.Snapshot().Watermarks())
	}

	// A new v2 batch is appended directly after the original confirmed bytes,
	// so the old prefix at its byte offsets is byte-for-byte unchanged.
	rec, err := db.ApplyBatch(Batch{ID: "upgrade-1", Events: []Event{originEvent("C", 1, at.Add(2*time.Millisecond))}})
	if err != nil {
		t.Fatal(err)
	}
	if rec.From != cp.Index+1 || rec.Through != cp.Index+1 {
		t.Fatalf("batch indices %d–%d after v1 index %d", rec.From, rec.Through, cp.Index)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(upgraded[:cp.Confirmed], oldBytes[:cp.Confirmed]) {
		t.Fatal("confirmed v1 prefix changed during upgrade")
	}
	cp2, err := readCheckpoint(filepath.Join(dir, CheckpointName))
	if err != nil {
		t.Fatal(err)
	}
	if cp2.Version != 2 || cp2.Confirmed <= cp.Confirmed || cp2.Index != cp.Index+1 {
		t.Fatalf("checkpoint after upgrade %+v", cp2)
	}
}

func TestPartialBatchIsInvisibleUntilConfirmed(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(500, 0).UTC()
	var reject string
	db, err := Open(dir, JournalHooks{BeforeConfirm: func(cp Checkpoint) error {
		if reject != "" && cp.Version == 2 && cp.Index >= 3 {
			return errors.New("controlled failure before confirmation")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	first := Batch{ID: "batch-a", Events: []Event{originEvent("A", 1, at), originEvent("B", 1, at)}}
	if _, err := db.ApplyBatch(first); err != nil {
		t.Fatal(err)
	}
	settled := db.Snapshot().Revision()
	index := db.Index()

	second := Batch{ID: "batch-b", Events: []Event{originEvent("C", 1, at), originEvent("D", 1, at)}}
	reject = "batch-b"
	if _, err := db.ApplyBatch(second); err == nil {
		t.Fatal("expected unconfirmed batch to fail")
	}
	if db.Snapshot().Revision() != settled || db.Index() != index {
		t.Fatal("a partially landed batch changed visible state")
	}
	if _, ok := db.BatchMark("batch-b"); ok {
		t.Fatal("unconfirmed batch was recorded as confirmed")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: the unconfirmed batch record is an unconfirmed tail and is removed.
	db, err = Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.Index() != index || db.Snapshot().Revision() != settled {
		t.Fatalf("reopen exposed unconfirmed batch: index %d revision %+v", db.Index(), db.Snapshot().Revision())
	}
	for _, id := range []neighbor.RouterID{"C", "D"} {
		if _, ok := db.Watermark(id); ok {
			t.Fatalf("unconfirmed origin %s survived recovery", id)
		}
	}

	// The same identity and content confirms exactly once.
	rec, err := db.ApplyBatch(second)
	if err != nil || rec.AlreadyConfirmed {
		t.Fatalf("retry after recovery: %+v %v", rec, err)
	}
	if rec.From != index+1 || rec.Through != index+2 {
		t.Fatalf("retry indices %d–%d", rec.From, rec.Through)
	}
	again, err := db.ApplyBatch(second)
	if err != nil || !again.AlreadyConfirmed || again.Disposition != Duplicate {
		t.Fatalf("duplicate retry: %+v %v", again, err)
	}
	if again.From != 0 || again.Through != 0 || db.Index() != rec.Through {
		t.Fatal("duplicate retry advanced the journal")
	}
	if db.Snapshot().Revision() != rec.Revision {
		t.Fatal("duplicate retry changed the view")
	}

	// A different payload under a confirmed identity is refused.
	conflict := Batch{ID: "batch-b", Events: []Event{originEvent("E", 1, at)}}
	if _, err := db.ApplyBatch(conflict); !errors.Is(err, ErrBatchConflict) {
		t.Fatalf("identity reuse: %v", err)
	}
}

func TestBatchAuditFindsEveryEvent(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(600, 0).UTC()
	events := []Event{
		originEvent("A", 1, at),
		originEvent("B", 1, at),
		originEvent("C", 1, at),
	}
	db, err := Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := db.ApplyBatch(Batch{ID: "triple", Events: events})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if lines := bytes.Count(b, []byte("\n")); lines != 1 {
		t.Fatalf("batch occupied %d journal records, want 1", lines)
	}
	report, err := Audit(bytes.NewReader(b), rec.From, rec.Through)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Events) != 3 {
		t.Fatalf("audit returned %d events", len(report.Events))
	}
	for i, view := range report.Events {
		if view.Batch != "triple" || view.Position != i+1 || view.Index != rec.From+uint64(i) {
			t.Fatalf("audit event %d: %+v", i, view)
		}
		if view.Origin != events[i].Envelope.Advertisement.Origin {
			t.Fatalf("audit event %d origin %s", i, view.Origin)
		}
	}
	partial, err := Audit(bytes.NewReader(b), rec.From+1, rec.From+1)
	if err != nil || len(partial.Events) != 1 || partial.Events[0].Position != 2 {
		t.Fatalf("single-event slice of batch: %+v %v", partial, err)
	}
}

func TestV2ReplayRestoresBatchIdentity(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(700, 0).UTC()
	batch := Batch{ID: "replayed", Events: []Event{originEvent("A", 1, at), originEvent("B", 1, at)}}
	db, err := Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ApplyBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	replayed, cp, err := ReplayV2(bytes.NewReader(b))
	if err != nil || cp.Index != 2 {
		t.Fatalf("replay %+v %v", cp, err)
	}
	if digest, ok := replayed.BatchMark("replayed"); !ok || digest != batchDigest("replayed", batch.Events) {
		t.Fatalf("replayed batch mark %q %v", digest, ok)
	}
	if _, err := replayed.ApplyBatch(batch); err != nil {
		t.Fatal(err)
	}
	if replayed.Index() != 2 {
		t.Fatal("replayed identity did not deduplicate")
	}
}

func TestBatchRejectsInvalidShapes(t *testing.T) {
	db := New()
	at := time.Unix(800, 0).UTC()
	if _, err := db.ApplyBatch(Batch{ID: "empty"}); err == nil {
		t.Fatal("empty batch accepted")
	}
	tooMany := make([]Event, MaxBatchEvents+1)
	for i := range tooMany {
		tooMany[i] = originEvent("A", uint64(i+1), at)
	}
	if _, err := db.ApplyBatch(Batch{ID: "huge", Events: tooMany}); err == nil {
		t.Fatal("oversized batch accepted")
	}
	for _, id := range []string{" has space", "bad/slash", strings.Repeat("x", maxBatchIDBytes+1)} {
		if _, err := db.ApplyBatch(Batch{ID: id, Events: []Event{originEvent("A", 1, at)}}); err == nil {
			t.Fatalf("invalid identity %q accepted", id)
		}
	}
	// A batch is atomic: a later invalid event leaves no earlier one applied.
	bad := Batch{ID: "atomic", Events: []Event{
		originEvent("A", 1, at),
		{Kind: EventApply, At: at},
	}}
	if _, err := db.ApplyBatch(bad); err == nil {
		t.Fatal("invalid member accepted")
	}
	if db.Index() != 0 || len(db.Snapshot().Watermarks()) != 0 {
		t.Fatal("invalid batch partially applied")
	}
}

func TestV1ReplayIdentityIsPreserved(t *testing.T) {
	at := time.Unix(900, 0).UTC()
	events := []Event{originEvent("A", 1, at), originEvent("B", 1, at)}
	b := v1Bytes(t, events)
	db, cp, err := ReplayV1(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	if cp.Version != 1 || cp.Index != 2 {
		t.Fatalf("v1 replay checkpoint %+v", cp)
	}
	if len(db.Snapshot().Watermarks()) != 2 {
		t.Fatal("v1 identities not restored")
	}
	// A tampered digest is rejected rather than silently imported.
	tampered := bytes.Replace(b, []byte(`"sha256":"`), []byte(`"sha256":"0`), 1)
	if _, _, err := ReplayV1(bytes.NewReader(tampered)); err == nil {
		t.Fatal("tampered v1 digest accepted")
	}
}

func TestTornBatchRecordIsDiscardedOnOpen(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(950, 0).UTC()
	db, err := Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	first := Batch{ID: "settled", Events: []Event{originEvent("A", 1, at), originEvent("B", 1, at)}}
	if _, err := db.ApplyBatch(first); err != nil {
		t.Fatal(err)
	}
	index, revision := db.Index(), db.Snapshot().Revision()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Append a half-written v2 record, as if the process died mid-write and
	// the checkpoint never advanced.
	path := filepath.Join(dir, JournalName)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"version":2,"index":3,"batch_id":"torn","events":[`); err != nil {
		t.Fatal(err)
	}
	f.Close()

	db, err = Open(dir, JournalHooks{})
	if err != nil {
		t.Fatalf("reopen rejected a torn tail: %v", err)
	}
	defer db.Close()
	if db.Index() != index || db.Snapshot().Revision() != revision {
		t.Fatal("torn record changed confirmed state")
	}
	if _, ok := db.BatchMark("torn"); ok {
		t.Fatal("torn record was treated as confirmed")
	}
	// A fresh batch appends cleanly after the recovered prefix.
	rec, err := db.ApplyBatch(Batch{ID: "next", Events: []Event{originEvent("C", 1, at)}})
	if err != nil || rec.From != index+1 {
		t.Fatalf("append after torn tail %+v %v", rec, err)
	}
}
