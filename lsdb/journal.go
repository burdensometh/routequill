package lsdb

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"routequill/neighbor"
)

const (
	JournalName    = "events-v1.jsonl"
	CheckpointName = "checkpoint-v1.json"
	maxRecordBytes = 24 << 20
)

type Frame struct {
	Version int    `json:"version"`
	Index   uint64 `json:"index"`
	Event   event  `json:"event"`
	Digest  string `json:"sha256"`
}

type Checkpoint struct {
	Version   int         `json:"version"`
	Index     uint64      `json:"index"`
	Confirmed int64       `json:"confirmed_bytes"`
	Revision  Revision    `json:"revision"`
	HighWater []Watermark `json:"high_water"`
}

type JournalHooks struct {
	BeforeConfirm  func(Checkpoint) error
	BeforeRecovery func(RecoveryRecord) error
}

// OpenOptions tunes journal recovery. Clock supplies the wall-clock instant at
// which a v1 journal is settled into its v2 remaining-lifetime ledger.
type OpenOptions struct {
	Hooks JournalHooks
	Clock func() time.Time
}

type journal struct {
	file   *os.File
	path   string
	index  uint64
	offset int64
	hooks  JournalHooks
}

func Open(dir string, hooks JournalHooks) (*Database, error) {
	return OpenWith(dir, OpenOptions{Hooks: hooks})
}

func OpenWith(dir string, opts OpenOptions) (*Database, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	checkpointPath := filepath.Join(dir, CheckpointName)
	cp, err := readCheckpoint(checkpointPath)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, JournalName), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	db, err := loadJournal(f, cp)
	if err != nil {
		f.Close()
		return nil, err
	}
	// Only a journal that actually contains confirmed v1 advertisements needs
	// a remaining-lifetime settlement. An empty directory must not acquire a
	// migration mark before its first event is ever written.
	if opts.Clock != nil && cp.Index > 0 {
		if _, err := db.migrateLifetime(dir, cp, opts.Clock(), opts.Hooks); err != nil {
			f.Close()
			return nil, err
		}
	}
	db.journal = &journal{file: f, path: checkpointPath, index: cp.Index, offset: cp.Confirmed, hooks: opts.Hooks}
	return db, nil
}

func readCheckpoint(path string) (Checkpoint, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return Checkpoint{Version: 1}, nil
	}
	if err != nil {
		return Checkpoint{}, err
	}
	defer f.Close()
	var cp Checkpoint
	if err := neighbor.DecodeJSON(f, 2<<20, &cp); err != nil {
		return Checkpoint{}, fmt.Errorf("checkpoint %s: %w", path, err)
	}
	if cp.Version != 1 || cp.Confirmed < 0 || (cp.Index == 0) != (cp.Confirmed == 0) {
		return Checkpoint{}, fmt.Errorf("invalid journal checkpoint")
	}
	return cp, nil
}

func loadJournal(f *os.File, cp Checkpoint) (*Database, error) {
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() < cp.Confirmed {
		return nil, fmt.Errorf("journal file ends before confirmed byte %d", cp.Confirmed)
	}
	db, actual, err := ReplayV1(io.NewSectionReader(f, 0, cp.Confirmed))
	if err != nil {
		return nil, err
	}
	if !sameCheckpoint(cp, actual) {
		return nil, fmt.Errorf("journal snapshot differs from checkpoint")
	}
	if stat.Size() > cp.Confirmed {
		if err := f.Truncate(cp.Confirmed); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
	}
	return db, nil
}

func equalWatermarks(a, b []Watermark) bool {
	if len(a) != len(b) {
		return false
	}
	for i, v := range a {
		if b[i] != v {
			return false
		}
	}
	return true
}

func checkpoint(g *GraphView, index uint64, offset int64) Checkpoint {
	return Checkpoint{Version: 1, Index: index, Confirmed: offset,
		Revision: g.Revision(), HighWater: g.Watermarks()}
}

func (j *journal) append(e event, g *GraphView) (bool, error) {
	if j.index == ^uint64(0) {
		return false, fmt.Errorf("journal index exhausted")
	}
	frame := Frame{Version: 1, Index: j.index + 1, Event: e, Digest: fingerprint(e)}
	b, err := json.Marshal(frame)
	if err != nil {
		return false, err
	}
	if len(b) > maxRecordBytes-1 {
		return false, fmt.Errorf("journal frame exceeds %d bytes", maxRecordBytes)
	}
	b = append(b, '\n')
	if err := j.file.Truncate(j.offset); err != nil {
		return false, err
	}
	if _, err := j.file.Seek(j.offset, io.SeekStart); err != nil {
		return false, err
	}
	if err := WriteAll(j.file, b); err != nil {
		return false, err
	}
	if err := j.file.Sync(); err != nil {
		return false, err
	}
	next := checkpoint(g, frame.Index, j.offset+int64(len(b)))
	published, err := ReplaceJSON(j.path, func() error {
		if j.hooks.BeforeConfirm != nil {
			return j.hooks.BeforeConfirm(next)
		}
		return nil
	}, next)
	if published {
		j.index = next.Index
		j.offset = next.Confirmed
	}
	return published, err
}

// ReplayV1 reads exact v1 frame boundaries. The caller chooses which prefix
// is confirmed; isolated offline recordings can supply the entire stream.
func ReplayV1(input io.Reader) (*Database, Checkpoint, error) {
	return replay(input, nil)
}

func replay(input io.Reader, observe func(Frame, *GraphView, *GraphView)) (*Database, Checkpoint, error) {
	db := New()
	reader := bufio.NewReaderSize(input, 32<<10)
	var count uint64
	var offset int64
	for {
		b, err := readLine(reader)
		if errors.Is(err, io.EOF) {
			return db, checkpoint(db.Snapshot(), count, offset), nil
		}
		if err != nil {
			return nil, Checkpoint{}, fmt.Errorf("journal frame %d: %w", count+1, err)
		}
		frame, err := decodeFrame(b, count+1)
		if err != nil {
			return nil, Checkpoint{}, err
		}
		next, err := preview(db.slots, frame.Event)
		if err != nil {
			return nil, Checkpoint{}, fmt.Errorf("journal frame %d: %w", frame.Index, err)
		}
		before := db.Snapshot()
		after := project(next, before)
		db.slots = next
		db.view.Store(after)
		if observe != nil {
			observe(frame, before, after)
		}
		count = frame.Index
		offset += int64(len(b))
	}
}

func readLine(r *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		s, err := r.ReadSlice('\n')
		if len(line)+len(s) > maxRecordBytes {
			return nil, fmt.Errorf("frame exceeds %d bytes", maxRecordBytes)
		}
		line = append(line, s...)
		switch {
		case err == nil:
			return line, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF) && len(line) > 0:
			return nil, io.ErrUnexpectedEOF
		default:
			return nil, err
		}
	}
}

func decodeFrame(b []byte, index uint64) (Frame, error) {
	var frame Frame
	if err := neighbor.DecodeJSON(bytes.NewReader(b), maxRecordBytes, &frame); err != nil {
		return Frame{}, fmt.Errorf("journal frame %d: %w", index, err)
	}
	if frame.Version != 1 || frame.Index != index || frame.Digest != strings.ToLower(frame.Digest) ||
		frame.Digest != fingerprint(frame.Event) {
		return Frame{}, fmt.Errorf("journal frame %d has incorrect identity or digest", index)
	}
	return frame, nil
}
