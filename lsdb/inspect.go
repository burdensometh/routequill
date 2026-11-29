package lsdb

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type JournalInspection struct {
	Format            string     `json:"format"`
	Checkpoint        Checkpoint `json:"checkpoint"`
	Bytes             int64      `json:"file_bytes"`
	Unconfirmed       int64      `json:"unconfirmed_bytes"`
	RequestedRevision *Revision  `json:"requested_revision,omitempty"`
}

// Inspect reads a stopped node's confirmed prefix without truncating its
// journal or changing any state. The format reports whether any confirmed
// frame uses the v2 batch record. A newer unconfirmed tail is described by
// size and never applied.
func Inspect(dir string, at uint64) (JournalInspection, error) {
	cp, err := readCheckpoint(filepath.Join(dir, CheckpointName))
	if err != nil {
		return JournalInspection{}, err
	}
	f, err := os.Open(filepath.Join(dir, JournalName))
	if err != nil {
		return JournalInspection{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return JournalInspection{}, err
	}
	if stat.Size() < cp.Confirmed {
		return JournalInspection{}, fmt.Errorf("checkpoint is beyond end of journal")
	}
	out := JournalInspection{Format: formatName(cp.Version), Bytes: stat.Size(), Unconfirmed: stat.Size() - cp.Confirmed}
	if at == 0 {
		initial := New().Snapshot().Revision()
		out.RequestedRevision = &initial
	}
	reader := io.NewSectionReader(f, 0, cp.Confirmed)
	_, actual, err := replay(reader, func(frame Frame, _ int, _, after *GraphView) {
		if frame.Version == 2 {
			out.Format = "v2"
		}
		revision := after.Revision()
		if revision.View == at {
			out.RequestedRevision = &revision
		}
	})
	if err != nil {
		return JournalInspection{}, err
	}
	if !sameCheckpoint(cp, actual) {
		return JournalInspection{}, fmt.Errorf("journal does not match confirmed state")
	}
	out.Checkpoint = actual
	return out, nil
}

func formatName(version int) string {
	if version == 2 {
		return "v2"
	}
	return "v1"
}

// ConfirmedBatches reports the batch identities present in the confirmed
// prefix of a stopped node's journal, keyed by identity, without truncating or
// modifying anything. It is safe to call while the node is stopped.
func ConfirmedBatches(dir string) (map[string]string, Checkpoint, error) {
	cp, err := readCheckpoint(filepath.Join(dir, CheckpointName))
	if err != nil {
		return nil, Checkpoint{}, err
	}
	f, err := os.Open(filepath.Join(dir, JournalName))
	if err != nil {
		if os.IsNotExist(err) && cp.Confirmed == 0 {
			return map[string]string{}, cp, nil
		}
		return nil, Checkpoint{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return nil, Checkpoint{}, err
	}
	if stat.Size() < cp.Confirmed {
		return nil, Checkpoint{}, fmt.Errorf("checkpoint is beyond end of journal")
	}
	db, actual, err := ReplayV1(io.NewSectionReader(f, 0, cp.Confirmed))
	if err != nil {
		return nil, Checkpoint{}, err
	}
	if !sameCheckpoint(cp, actual) {
		return nil, Checkpoint{}, fmt.Errorf("journal does not match confirmed state")
	}
	marks := make(map[string]string, len(db.batches))
	for id, digest := range db.batches {
		marks[id] = digest
	}
	return marks, actual, nil
}

// AuditConfirmed reports events in [from, through] from the confirmed prefix
// only. An unconfirmed tail is ignored rather than discarded, so a stopped node
// can be audited even after an interrupted submission.
func AuditConfirmed(dir string, from, through uint64) (AuditReport, error) {
	cp, err := readCheckpoint(filepath.Join(dir, CheckpointName))
	if err != nil {
		return AuditReport{}, err
	}
	f, err := os.Open(filepath.Join(dir, JournalName))
	if err != nil {
		return AuditReport{}, err
	}
	defer f.Close()
	return Audit(io.NewSectionReader(f, 0, cp.Confirmed), from, through)
}

func sameCheckpoint(expected, actual Checkpoint) bool {
	if expected.Index != actual.Index || expected.Confirmed != actual.Confirmed {
		return false
	}
	if expected.Index == 0 {
		return true
	}
	return expected.Revision == actual.Revision && equalWatermarks(expected.HighWater, actual.HighWater)
}
