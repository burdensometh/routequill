package converge

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dst, 0700); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCapturedV1StateUpgradesAndAcceptsBatch(t *testing.T) {
	dir := t.TempDir()
	copyDir(t, filepath.Join("..", "examples", "state-v1"), dir)

	original, err := os.ReadFile(filepath.Join(dir, lsdb.JournalName))
	if err != nil {
		t.Fatal(err)
	}
	var oldCp lsdb.Checkpoint
	if err := readJSON(filepath.Join(dir, lsdb.CheckpointName), &oldCp); err != nil {
		t.Fatal(err)
	}

	// Commit a two-event batch after the imported confirmed prefix.
	at := time.Unix(2_000, 0).UTC()
	doc := BatchDocument{Version: 2, BatchID: "captured-upgrade", Events: []lsdb.Event{
		applyVersioned("A", 3, 1, at),
		applyVersioned("B", 1, 5, at),
	}}
	rec, err := SubmitBatch(dir, doc)
	if err != nil {
		t.Fatal(err)
	}
	if rec.AlreadyConfirmed || rec.From != oldCp.Index+1 || rec.Through != oldCp.Index+2 {
		t.Fatalf("batch after import %+v (old index %d)", rec, oldCp.Index)
	}
	upgraded, err := os.ReadFile(filepath.Join(dir, lsdb.JournalName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(upgraded[:oldCp.Confirmed], original[:oldCp.Confirmed]) {
		t.Fatal("confirmed v1 bytes moved during upgrade")
	}
	var newCp lsdb.Checkpoint
	if err := readJSON(filepath.Join(dir, lsdb.CheckpointName), &newCp); err != nil {
		t.Fatal(err)
	}
	if newCp.Version != 2 || newCp.Index != rec.Through || newCp.Confirmed <= oldCp.Confirmed {
		t.Fatalf("checkpoint after upgrade %+v", newCp)
	}

	// The imported prefix keeps its original source versions and results.
	inspection, err := lsdb.Inspect(dir, oldCp.Revision.View)
	if err != nil {
		t.Fatal(err)
	}
	if inspection.RequestedRevision == nil || *inspection.RequestedRevision != oldCp.Revision {
		t.Fatalf("imported revision lost: %+v", inspection)
	}

	// Resubmitting the identical document confirms nothing further, and the
	// audit still locates every member of the batch.
	again, err := SubmitBatch(dir, doc)
	if err != nil || !again.AlreadyConfirmed || again.Disposition != lsdb.Duplicate {
		t.Fatalf("repeat submit %+v %v", again, err)
	}
	report, err := BatchAudit(dir, rec.From, rec.Through)
	if err != nil || len(report.Events) != 2 {
		t.Fatalf("audit %+v %v", report, err)
	}
	for i, view := range report.Events {
		if view.Batch != doc.BatchID || view.Position != i+1 || view.Origin != []neighbor.RouterID{"A", "B"}[i] {
			t.Fatalf("audit member %d: %+v", i, view)
		}
	}
	if _, ok, err := BatchMark(dir, doc.BatchID); err != nil || !ok {
		t.Fatalf("mark: %v %v", ok, err)
	}
	if _, ok, err := BatchMark(dir, "unknown"); err != nil || ok {
		t.Fatalf("unknown mark: %v %v", ok, err)
	}
}

func TestInterruptedBatchIsInvisibleAndRetryConfirmsOnce(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(2_100, 0).UTC()
	var reject bool
	db, err := lsdb.Open(dir, lsdb.JournalHooks{BeforeConfirm: func(next lsdb.Checkpoint) error {
		if reject {
			return errors.New("controlled crash before confirmation")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	seed := lsdb.Batch{ID: "seed", Events: []lsdb.Event{applyEvent("A", 1, at)}}
	if _, err := db.ApplyBatch(seed); err != nil {
		t.Fatal(err)
	}
	var cp lsdb.Checkpoint
	if err := readJSON(filepath.Join(dir, lsdb.CheckpointName), &cp); err != nil {
		t.Fatal(err)
	}

	// Interrupt a two-event batch after its record was written and synced but
	// before the checkpoint replaced. This is the "partly landed" case.
	reject = true
	doc := BatchDocument{Version: 2, BatchID: "inflight", Events: []lsdb.Event{
		applyEvent("B", 1, at),
		applyEvent("C", 1, at),
	}}
	if _, err := db.ApplyBatch(lsdb.Batch{ID: doc.BatchID, Events: doc.Events}); err == nil {
		t.Fatal("expected interrupted confirmation")
	}
	if db.Index() != cp.Index || db.Snapshot().Revision() != cp.Revision {
		t.Fatal("partly landed batch changed visible state")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// A stopped-state read must not expose the batch.
	if _, ok, err := BatchMark(dir, doc.BatchID); err != nil || ok {
		t.Fatalf("unconfirmed batch visible: %v %v", ok, err)
	}

	// Recovery discards the tail, then the identical submission confirms once.
	rec, err := SubmitBatch(dir, doc)
	if err != nil || rec.AlreadyConfirmed {
		t.Fatalf("first confirm after recovery %+v %v", rec, err)
	}
	if rec.From != cp.Index+1 || rec.Through != cp.Index+2 {
		t.Fatalf("indices %d–%d", rec.From, rec.Through)
	}
	again, err := SubmitBatch(dir, doc)
	if err != nil || !again.AlreadyConfirmed {
		t.Fatalf("duplicate after recovery %+v %v", again, err)
	}
	if digest, ok, err := BatchMark(dir, doc.BatchID); err != nil || !ok || digest != rec.Digest {
		t.Fatalf("mark after confirm %q %v %v", digest, ok, err)
	}
	report, err := BatchAudit(dir, rec.From, rec.Through)
	if err != nil || len(report.Events) != 2 || report.Events[1].Origin != "C" {
		t.Fatalf("audit after recovery %+v %v", report, err)
	}
}

func TestBatchIdentityConflictIsRefused(t *testing.T) {
	dir := t.TempDir()
	at := time.Unix(2_200, 0).UTC()
	doc := BatchDocument{Version: 2, BatchID: "fixed", Events: []lsdb.Event{applyEvent("A", 1, at)}}
	if _, err := SubmitBatch(dir, doc); err != nil {
		t.Fatal(err)
	}
	conflict := BatchDocument{Version: 2, BatchID: "fixed", Events: []lsdb.Event{applyEvent("B", 1, at)}}
	if _, err := SubmitBatch(dir, conflict); !errors.Is(err, lsdb.ErrBatchConflict) {
		t.Fatalf("conflict accepted: %v", err)
	}
	if _, err := SubmitBatch(dir, BatchDocument{Version: 1, BatchID: "x", Events: doc.Events}); err == nil {
		t.Fatal("v1 batch document accepted")
	}
}

func applyEvent(id neighbor.RouterID, seq uint64, at time.Time) lsdb.Event {
	return applyVersioned(id, 1, seq, at)
}

func applyVersioned(id neighbor.RouterID, incarnation, seq uint64, at time.Time) lsdb.Event {
	env := lsdb.Envelope{Advertisement: lsdb.Advertisement{
		Origin: id, Version: lsdb.Version{Incarnation: incarnation, Sequence: seq}, ValidForMS: 3_600_000,
	}}
	return lsdb.Event{Kind: lsdb.EventApply, At: at, Envelope: &env}
}

func readJSON(path string, target any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, target)
}
