package converge

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"routequill/lsdb"
)

// BatchDocument is the v2 batch file accepted by the operator command. Every
// member shares the document's identity, so resubmitting the exact same file
// confirms at most once. ObservedAt supplies a clock for events that omit one.
type BatchDocument struct {
	Version    int          `json:"version"`
	BatchID    string       `json:"batch_id"`
	ObservedAt string       `json:"observed_at,omitempty"`
	Events     []lsdb.Event `json:"events"`
}

func (d BatchDocument) batch() (lsdb.Batch, error) {
	if d.Version != 2 {
		return lsdb.Batch{}, fmt.Errorf("batch document version must be 2")
	}
	if len(d.Events) == 0 || len(d.Events) > lsdb.MaxBatchEvents {
		return lsdb.Batch{}, fmt.Errorf("batch document must carry 1–%d events", lsdb.MaxBatchEvents)
	}
	var at time.Time
	if d.ObservedAt != "" {
		parsed, err := time.Parse(time.RFC3339Nano, d.ObservedAt)
		if err != nil {
			return lsdb.Batch{}, fmt.Errorf("observed_at: %w", err)
		}
		at = parsed
	}
	return lsdb.Batch{ID: d.BatchID, At: at, Events: d.Events}, nil
}

// SubmitBatch applies one v2 batch to a stopped node's durable state. It claims
// the same state lock as a running node, opens the source journal (importing a
// v1-only directory at its original byte watermark), confirms the batch as a
// single record, and releases the lock. Because a batch is confirmed by one
// checkpoint advance, an interrupted submission leaves every member invisible
// after recovery; resubmitting the same identity then confirms it exactly once.
func SubmitBatch(dir string, doc BatchDocument) (lsdb.BatchReceipt, error) {
	batch, err := doc.batch()
	if err != nil {
		return lsdb.BatchReceipt{}, err
	}
	db, closeDB, err := openStopped(dir)
	if err != nil {
		return lsdb.BatchReceipt{}, err
	}
	defer closeDB()
	return db.ApplyBatch(batch)
}

// BatchAudit reads a stopped node's confirmed journal prefix and reports the
// events in [from, through]. Every member of a batch is reported individually.
// An unconfirmed tail is not read.
func BatchAudit(dir string, from, through uint64) (lsdb.AuditReport, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return lsdb.AuditReport{}, err
	}
	lock, err := claim(abs, ".lock")
	if err != nil {
		return lsdb.AuditReport{}, err
	}
	defer lock.Close()
	return lsdb.AuditConfirmed(abs, from, through)
}

// BatchMark reports whether a batch identity is confirmed in a stopped node's
// state without changing anything. It reads only the confirmed prefix, so an
// unconfirmed tail is described as absent rather than discarded.
func BatchMark(dir, id string) (string, bool, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", false, err
	}
	lock, err := claim(abs, ".lock")
	if err != nil {
		return "", false, err
	}
	defer lock.Close()
	marks, _, err := lsdb.ConfirmedBatches(abs)
	if err != nil {
		return "", false, err
	}
	digest, ok := marks[id]
	return digest, ok, nil
}

// ConfirmedBatchesReport is the read-only view of a stopped node's confirmed
// batch identities and their content digests.
type ConfirmedBatchesReport struct {
	Checkpoint lsdb.Checkpoint  `json:"checkpoint"`
	Batches    []ConfirmedBatch `json:"batches"`
}

// ConfirmedBatch is one batch identity present in the confirmed prefix.
type ConfirmedBatch struct {
	Batch  string `json:"batch_id"`
	Digest string `json:"sha256"`
}

// ConfirmedBatches lists the batch identities in a stopped node's confirmed
// journal prefix without modifying any file.
func ConfirmedBatches(dir string) (ConfirmedBatchesReport, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return ConfirmedBatchesReport{}, err
	}
	lock, err := claim(abs, ".lock")
	if err != nil {
		return ConfirmedBatchesReport{}, err
	}
	defer lock.Close()
	marks, cp, err := lsdb.ConfirmedBatches(abs)
	if err != nil {
		return ConfirmedBatchesReport{}, err
	}
	out := ConfirmedBatchesReport{Checkpoint: cp, Batches: make([]ConfirmedBatch, 0, len(marks))}
	for id, digest := range marks {
		out.Batches = append(out.Batches, ConfirmedBatch{Batch: id, Digest: digest})
	}
	sortConfirmed(out.Batches)
	return out, nil
}

func sortConfirmed(b []ConfirmedBatch) {
	slices.SortFunc(b, func(x, y ConfirmedBatch) int { return strings.Compare(x.Batch, y.Batch) })
}

// openStopped claims a stopped node's state directory and opens its journal.
// Claiming the same lock a running node holds prevents a separate process from
// appending while the node still owns the files.
func openStopped(dir string) (*lsdb.Database, func(), error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(abs, 0700); err != nil {
		return nil, nil, err
	}
	lock, err := claim(abs, ".lock")
	if err != nil {
		return nil, nil, err
	}
	db, err := lsdb.Open(abs, lsdb.JournalHooks{})
	if err != nil {
		lock.Close()
		return nil, nil, err
	}
	return db, func() {
		db.Close()
		lock.Close()
	}, nil
}
