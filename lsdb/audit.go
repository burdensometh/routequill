package lsdb

import (
	"fmt"
	"io"
	"slices"

	"routequill/neighbor"
)

// EventView identifies one source event by its global journal index. Batched
// events carry their batch identity and one-based position inside that batch,
// so an audit can find every member of a batch even though it shares a frame.
type EventView struct {
	Index    uint64              `json:"index"`
	Batch    string              `json:"batch_id,omitempty"`
	Position int                 `json:"batch_position,omitempty"`
	Kind     string              `json:"kind"`
	Origin   neighbor.RouterID   `json:"origin,omitempty"`
	Version  *Version            `json:"origin_version,omitempty"`
	Expired  []neighbor.RouterID `json:"expired,omitempty"`
	Revision Revision            `json:"revision"`
	Added    []Edge              `json:"added_edges,omitempty"`
	Removed  []Edge              `json:"removed_edges,omitempty"`
	Changed  []EdgeChange        `json:"changed_edges,omitempty"`
}

type EdgeChange struct {
	Before Edge `json:"before"`
	After  Edge `json:"after"`
}

type AuditReport struct {
	Checkpoint Checkpoint  `json:"checkpoint"`
	From       uint64      `json:"from"`
	Through    uint64      `json:"through"`
	Events     []EventView `json:"events"`
}

// Audit reports every event whose global index lies in [from, through].
// Events that share a v2 batch frame are reported individually, in order.
func Audit(input io.Reader, from, through uint64) (AuditReport, error) {
	if from == 0 || through < from || through-from >= MaxBatchEvents {
		return AuditReport{}, fmt.Errorf("journal audit supports 1–%d consecutive events", MaxBatchEvents)
	}
	result := AuditReport{From: from, Through: through, Events: []EventView{}}
	_, cp, err := replay(input, func(frame Frame, pos int, before, after *GraphView) {
		index := frame.Index + uint64(pos)
		if index < from || index > through {
			return
		}
		e := frame.Events[pos]
		v := EventView{Index: index, Batch: frame.Batch, Kind: string(e.Kind),
			Expired: slices.Clone(e.Expired), Revision: after.Revision()}
		if frame.Version == 2 {
			v.Position = pos + 1
		}
		if e.Envelope != nil {
			a := e.Envelope.Advertisement
			v.Origin = a.Origin
			v.Version = &a.Version
		}
		v.Added, v.Removed, v.Changed = edgeDiff(before.all, after.all)
		result.Events = append(result.Events, v)
	})
	if err != nil {
		return AuditReport{}, err
	}
	result.Checkpoint = cp
	return result, nil
}

func edgeDiff(a, b []Edge) ([]Edge, []Edge, []EdgeChange) {
	var added, removed []Edge
	var changed []EdgeChange
	for len(a) > 0 && len(b) > 0 {
		switch order := compareEdge(a[0], b[0]); {
		case order < 0:
			removed = append(removed, a[0])
			a = a[1:]
		case order > 0:
			added = append(added, b[0])
			b = b[1:]
		default:
			if a[0].Cost != b[0].Cost {
				changed = append(changed, EdgeChange{Before: a[0], After: b[0]})
			}
			a, b = a[1:], b[1:]
		}
	}
	removed = append(removed, a...)
	added = append(added, b...)
	return added, removed, changed
}

func compareEdge(a, b Edge) int {
	if a.From < b.From || (a.From == b.From && a.To < b.To) {
		return -1
	}
	if a.From > b.From || (a.From == b.From && a.To > b.To) {
		return 1
	}
	return 0
}
