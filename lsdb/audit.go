package lsdb

import (
	"fmt"
	"io"
	"slices"

	"routequill/neighbor"
)

type EventView struct {
	Index    uint64              `json:"index"`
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

func Audit(input io.Reader, from, through uint64) (AuditReport, error) {
	if from == 0 || through < from || through-from >= 1024 {
		return AuditReport{}, fmt.Errorf("journal audit supports 1–1024 consecutive events")
	}
	result := AuditReport{From: from, Through: through, Events: []EventView{}}
	_, cp, err := replay(input, func(frame Frame, before, after *GraphView) {
		if frame.Index < from || frame.Index > through {
			return
		}
		v := EventView{Index: frame.Index, Kind: string(frame.Event.Kind),
			Expired: slices.Clone(frame.Event.Expired), Revision: after.Revision()}
		if frame.Event.Envelope != nil {
			a := frame.Event.Envelope.Advertisement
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
	if a.From != b.From {
		if a.From < b.From {
			return -1
		}
		return 1
	}
	if a.To != b.To {
		if a.To < b.To {
			return -1
		}
		return 1
	}
	return neighbor.CompareLinkIDs(a.Link, b.Link)
}
