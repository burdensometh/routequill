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

	"routequill/neighbor"
)

const (
	// JournalName is the source journal. Its historical v1 name is retained so
	// existing byte watermarks and tooling keep addressing the same file.
	// Confirmed v1 records remain valid at their original offsets; new records
	// use the v2 batch frame. The checkpoint version advances to 2 once the
	// first v2 record is confirmed.
	JournalName    = "events-v1.jsonl"
	CheckpointName = "checkpoint-v1.json"

	// JournalV1Name and CheckpointV1Name name the frozen v1 view of the same
	// files, for callers that reason in terms of the old format.
	JournalV1Name    = JournalName
	CheckpointV1Name = CheckpointName

	// JournalV2Name and CheckpointV2Name name the same files under their
	// batch-capable format.
	JournalV2Name    = JournalName
	CheckpointV2Name = CheckpointName

	maxRecordBytes = 24 << 20
)

// Frame is one parsed journal line. Version 1 frames carry exactly one event;
// version 2 frames carry a batch identity and one or more events.
type Frame struct {
	Version int
	Index   uint64
	Batch   string
	Events  []Event
	Digest  string
}

// Start is the first global event index covered by the frame.
func (f Frame) Start() uint64 { return f.Index }

// Through is the last global event index covered by the frame.
func (f Frame) Through() uint64 { return f.Index + uint64(len(f.Events)) - 1 }

// Count is the number of events in the frame.
func (f Frame) Count() int { return len(f.Events) }

type Checkpoint struct {
	Version   int         `json:"version"`
	Index     uint64      `json:"index"`
	Confirmed int64       `json:"confirmed_bytes"`
	Revision  Revision    `json:"revision"`
	HighWater []Watermark `json:"high_water"`
}

type JournalHooks struct {
	BeforeConfirm func(Checkpoint) error
}

type journal struct {
	file    *os.File
	path    string
	offset  int64
	version int
	hooks   JournalHooks
}

// Open opens the source journal in dir. A directory left by a v1 node is
// upgraded in place: the confirmed v1 prefix is read at its original byte
// watermark, and its index, revision and high-water vector carry over
// unchanged. New batches append v2 records directly after that prefix.
func Open(dir string, hooks JournalHooks) (*Database, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	cpPath := filepath.Join(dir, CheckpointName)
	cp, err := readCheckpoint(cpPath)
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
	version := max(cp.Version, db.journalVersion)
	db.journal = &journal{file: f, path: cpPath, offset: cp.Confirmed, version: version, hooks: hooks}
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
	if (cp.Version != 1 && cp.Version != 2) || cp.Confirmed < 0 ||
		(cp.Index == 0) != (cp.Confirmed == 0) {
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
	db, actual, err := replay(io.NewSectionReader(f, 0, cp.Confirmed), nil)
	if err != nil {
		return nil, err
	}
	if !sameCheckpoint(cp, actual) {
		return nil, fmt.Errorf("journal snapshot differs from checkpoint")
	}
	// A directory may have been marked v2 by a batch that was later rolled
	// back with its unconfirmed tail; report the highest format actually
	// present so a fresh append records an accurate checkpoint version.
	db.journalVersion = actual.Version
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

func checkpoint(g *GraphView, version int, index uint64, offset int64) Checkpoint {
	return Checkpoint{Version: version, Index: index, Confirmed: offset,
		Revision: g.Revision(), HighWater: g.Watermarks()}
}

// appendSolo writes one frozen v1 record. Implicit source operations keep this
// historical shape so an upgraded journal's new single-event records remain
// readable by old tools, and an untouched directory stays byte-identical.
func (j *journal) appendSolo(index uint64, e Event, g *GraphView) (bool, error) {
	if index == 0 {
		return false, fmt.Errorf("journal index is invalid")
	}
	frame := frameV1{Version: 1, Index: index, Event: e, Digest: fingerprint(e)}
	b, err := json.Marshal(frame)
	if err != nil {
		return false, err
	}
	return j.appendFrame(b, index, 1, g, 1)
}

// appendBatch writes one durable v2 record and then publishes the matching
// byte watermark. Until the new checkpoint replaces the old one, the record is
// only an unconfirmed tail and recovery discards the whole batch.
func (j *journal) appendBatch(first uint64, batch Batch, g *GraphView) (bool, error) {
	count := uint64(len(batch.Events))
	if count == 0 || count > MaxBatchEvents || first == 0 || first > ^uint64(0)-count+1 {
		return false, fmt.Errorf("journal batch index or size is invalid")
	}
	frame := frameV2{Version: 2, Index: first, Batch: batch.ID, Events: batch.Events,
		Digest: batchDigest(batch.ID, batch.Events)}
	b, err := json.Marshal(frame)
	if err != nil {
		return false, err
	}
	return j.appendFrame(b, first, count, g, 2)
}

// appendFrame performs the write/sync/checkpoint sequence shared by both record
// shapes. The version recorded in the checkpoint is the highest format the
// confirmed prefix contains.
func (j *journal) appendFrame(b []byte, first, count uint64, g *GraphView, version int) (bool, error) {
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
	if version < j.version {
		version = j.version
	}
	next := checkpoint(g, version, first+count-1, j.offset+int64(len(b)))
	published, err := ReplaceJSON(j.path, func() error {
		if j.hooks.BeforeConfirm != nil {
			return j.hooks.BeforeConfirm(next)
		}
		return nil
	}, next)
	if published {
		j.offset = next.Confirmed
		j.version = version
	}
	return published, err
}

// ReplayV1 reads exact journal frame boundaries, accepting both frozen v1
// records and v2 batch records at their original offsets. The caller chooses
// which prefix is confirmed; isolated offline recordings can supply the whole
// stream.
func ReplayV1(input io.Reader) (*Database, Checkpoint, error) {
	return replay(input, nil)
}

// ReplayV2 is the batch-journal name for the same reader.
func ReplayV2(input io.Reader) (*Database, Checkpoint, error) { return replay(input, nil) }

// Replay is a format-neutral alias for ReplayV1.
func Replay(input io.Reader) (*Database, Checkpoint, error) { return replay(input, nil) }

func replay(input io.Reader, observe func(Frame, int, *GraphView, *GraphView)) (*Database, Checkpoint, error) {
	db := New()
	reader := bufio.NewReaderSize(input, 32<<10)
	var offset int64
	version := 1
	for {
		b, err := readLine(reader)
		if errors.Is(err, io.EOF) {
			db.journalVersion = version
			return db, checkpoint(db.Snapshot(), version, db.index, offset), nil
		}
		if err != nil {
			return nil, Checkpoint{}, fmt.Errorf("journal frame %d: %w", db.index+1, err)
		}
		frame, err := decodeFrame(b, db.index+1)
		if err != nil {
			return nil, Checkpoint{}, err
		}
		if frame.Version == 2 {
			version = 2
			if _, ok := db.batches[frame.Batch]; ok {
				return nil, Checkpoint{}, fmt.Errorf("journal frame at index %d repeats batch %s",
					frame.Index, frame.Batch)
			}
		}
		for pos := range frame.Events {
			next, err := preview(db.slots, frame.Events[pos])
			if err != nil {
				return nil, Checkpoint{}, fmt.Errorf("journal frame %d event %d: %w",
					frame.Index, pos+1, err)
			}
			before := db.Snapshot()
			after := project(next, before)
			db.slots = next
			db.view.Store(after)
			if observe != nil {
				observe(frame, pos, before, after)
			}
		}
		if frame.Version == 2 {
			db.batches[frame.Batch] = frame.Digest
		}
		db.index = frame.Through()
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

type frameV1 struct {
	Version int    `json:"version"`
	Index   uint64 `json:"index"`
	Event   Event  `json:"event"`
	Digest  string `json:"sha256"`
}

type frameV2 struct {
	Version int     `json:"version"`
	Index   uint64  `json:"index"`
	Batch   string  `json:"batch_id"`
	Events  []Event `json:"events"`
	Digest  string  `json:"sha256"`
}

type frameJSON struct {
	Version int     `json:"version"`
	Index   uint64  `json:"index"`
	Batch   *string `json:"batch_id,omitempty"`
	Event   *Event  `json:"event,omitempty"`
	Events  []Event `json:"events,omitempty"`
	Digest  string  `json:"sha256"`
}

func decodeFrame(b []byte, index uint64) (Frame, error) {
	var raw frameJSON
	if err := neighbor.DecodeJSON(bytes.NewReader(b), maxRecordBytes, &raw); err != nil {
		return Frame{}, fmt.Errorf("journal frame %d: %w", index, err)
	}
	if raw.Index != index || raw.Digest != strings.ToLower(raw.Digest) {
		return Frame{}, fmt.Errorf("journal frame %d has incorrect identity or digest", index)
	}
	switch raw.Version {
	case 1:
		if raw.Event == nil || len(raw.Events) != 0 || raw.Batch != nil ||
			raw.Digest != fingerprint(*raw.Event) {
			return Frame{}, fmt.Errorf("journal frame %d has incorrect identity or digest", index)
		}
		return Frame{Version: 1, Index: index, Events: []Event{*raw.Event}, Digest: raw.Digest}, nil
	case 2:
		if raw.Event != nil || raw.Batch == nil || len(raw.Events) == 0 ||
			len(raw.Events) > MaxBatchEvents {
			return Frame{}, fmt.Errorf("journal frame %d has an invalid batch shape", index)
		}
		if err := validateBatchID(*raw.Batch); err != nil {
			return Frame{}, fmt.Errorf("journal frame %d: %w", index, err)
		}
		if raw.Digest != batchDigest(*raw.Batch, raw.Events) {
			return Frame{}, fmt.Errorf("journal frame %d has incorrect identity or digest", index)
		}
		return Frame{Version: 2, Index: index, Batch: *raw.Batch, Events: raw.Events, Digest: raw.Digest}, nil
	default:
		return Frame{}, fmt.Errorf("journal frame %d has unsupported version %d", index, raw.Version)
	}
}
