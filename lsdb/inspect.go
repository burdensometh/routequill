package lsdb

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type JournalInspection struct {
	Checkpoint        Checkpoint `json:"checkpoint"`
	Bytes             int64      `json:"file_bytes"`
	Unconfirmed       int64      `json:"unconfirmed_bytes"`
	RequestedRevision *Revision  `json:"requested_revision,omitempty"`
}

// Inspect reads a stopped node's committed prefix without truncating its
// journal or changing any state. A newer unconfirmed tail is described by size.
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
	out := JournalInspection{Bytes: stat.Size(), Unconfirmed: stat.Size() - cp.Confirmed}
	if at == 0 {
		initial := New().Snapshot().Revision()
		out.RequestedRevision = &initial
	}
	reader := io.NewSectionReader(f, 0, cp.Confirmed)
	_, actual, err := replay(reader, func(_ Frame, _, after *GraphView) {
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

func sameCheckpoint(expected, actual Checkpoint) bool {
	if expected.Index != actual.Index || expected.Confirmed != actual.Confirmed {
		return false
	}
	if expected.Index == 0 {
		return true
	}
	return expected.Revision == actual.Revision && equalWatermarks(expected.HighWater, actual.HighWater)
}
