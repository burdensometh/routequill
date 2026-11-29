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
		delta := DiffEdges(before, after)
		v.Added, v.Removed, v.Changed = delta.Added, delta.Removed, delta.Changed
		result.Events = append(result.Events, v)
	})
	if err != nil {
		return AuditReport{}, err
	}
	result.Checkpoint = cp
	return result, nil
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
