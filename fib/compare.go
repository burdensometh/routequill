package fib

import (
	"fmt"
	"net/netip"
	"slices"

	"routequill/neighbor"
	"routequill/route"
)

type ChangeKind string

const (
	Added   ChangeKind = "added"
	Removed ChangeKind = "removed"
	Changed ChangeKind = "changed"
)

type RouteChange struct {
	Kind   ChangeKind       `json:"kind"`
	Prefix netip.Prefix     `json:"prefix"`
	Before *route.Candidate `json:"before,omitempty"`
	After  *route.Candidate `json:"after,omitempty"`
}

type Difference struct {
	Router         neighbor.RouterID `json:"router"`
	Before         uint64            `json:"before_generation"`
	After          uint64            `json:"after_generation"`
	SameSource     bool              `json:"same_source"`
	SameForwarding bool              `json:"same_forwarding"`
	Summary        Summary           `json:"summary"`
	Changes        []RouteChange     `json:"changes"`
	Partial        bool              `json:"partial"`
}

func Compare(before, after *Snapshot, limit int) (Difference, error) {
	if before == nil || after == nil || before.image.Router != after.image.Router {
		return Difference{}, fmt.Errorf("FIB comparison requires images from the same router")
	}
	if limit < 0 || limit > neighbor.MaxPrefixes {
		return Difference{}, fmt.Errorf("invalid comparison limit")
	}
	result := Difference{Router: before.image.Router, Before: before.Generation(), After: after.Generation(),
		SameSource: before.Source() == after.Source(), Changes: make([]RouteChange, 0)}
	mergeRoutes(before.image.Routes, after.image.Routes, func(kind ChangeKind, old, new *route.Candidate) {
		switch kind {
		case Added:
			result.Summary.Added++
		case Changed:
			result.Summary.Changed++
		case Removed:
			result.Summary.Removed++
		}
		if len(result.Changes) >= limit {
			result.Partial = true
			return
		}
		change := RouteChange{Kind: kind}
		if old != nil {
			value := route.CloneCandidate(*old)
			change.Prefix = value.Prefix
			change.Before = &value
		}
		if new != nil {
			value := route.CloneCandidate(*new)
			change.Prefix = value.Prefix
			change.After = &value
		}
		result.Changes = append(result.Changes, change)
	})
	result.SameForwarding = forwardingEqual(before.image.Routes, after.image.Routes)
	equivalent := result.Summary.Added+result.Summary.Removed+result.Summary.Changed == 0
	result.Summary.MetadataOnly = equivalent && !result.SameSource
	result.Summary.NoChange = equivalent && result.SameSource
	return result, nil
}

func forwardingEqual(a, b []route.Candidate) bool {
	if len(a) != len(b) {
		return false
	}
	for i, old := range a {
		now := b[i]
		if old.Prefix != now.Prefix || old.Local != now.Local || !slices.Equal(old.NextHops, now.NextHops) ||
			!slices.Equal(old.NextLinks, now.NextLinks) {
			return false
		}
	}
	return true
}

func mergeRoutes(a, b []route.Candidate, use func(ChangeKind, *route.Candidate, *route.Candidate)) {
	for len(a) > 0 && len(b) > 0 {
		switch order := route.ComparePrefix(a[0].Prefix, b[0].Prefix); {
		case order < 0:
			use(Removed, &a[0], nil)
			a = a[1:]
		case order > 0:
			use(Added, nil, &b[0])
			b = b[1:]
		default:
			if !route.Equal(a[0], b[0]) {
				use(Changed, &a[0], &b[0])
			}
			a, b = a[1:], b[1:]
		}
	}
	for i := range a {
		use(Removed, &a[i], nil)
	}
	for i := range b {
		use(Added, nil, &b[i])
	}
}
