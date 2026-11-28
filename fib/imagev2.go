package fib

import (
	"net/netip"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

// HashV2 marks an image whose remote routes resolve their first hops through a
// reusable, reference-counted group table.
const HashV2 = 2

// ImageNameV2 is the durable v2 image. ImageName remains the legacy v1 image,
// which is never overwritten once a v2 image exists.
const ImageNameV2 = "fib-v2.json"

// GroupV2 is an ordered first-hop vector shared by every remote route that
// references it. Member order is significant: two groups with the same members
// in a different order are distinct groups, because flow hashing is positional.
type GroupV2 struct {
	ID      uint32              `json:"id"`
	Members []neighbor.RouterID `json:"members"`
}

// RouteV2 is a v2 installed route. Local routes carry no group reference;
// remote routes resolve NextHop through the image-level group table.
type RouteV2 struct {
	Prefix  netip.Prefix        `json:"prefix"`
	Local   bool                `json:"local"`
	Metric  uint64              `json:"metric"`
	Origins []neighbor.RouterID `json:"origins"`
	GroupID uint32              `json:"group_id,omitempty"`
}

// ImageV2 is the group-referencing forwarding image. Routes and the group
// table are published together in one file, so a reader always sees a complete
// old table or a complete new table, never a half-switched pair.
type ImageV2 struct {
	Version     int               `json:"version"`
	Router      neighbor.RouterID `json:"router"`
	Generation  uint64            `json:"generation"`
	Source      lsdb.Revision     `json:"source_revision"`
	Watermarks  []lsdb.Watermark  `json:"source_vector"`
	HashVersion int               `json:"hash_version"`
	Install     Summary           `json:"install"`
	Groups      []GroupV2         `json:"groups"`
	Routes      []RouteV2         `json:"routes"`
	Digest      string            `json:"sha256"`
}

// buildImageV2 translates canonical v1 candidates into the v2 group-referenced
// layout. Groups are keyed by their ordered member vector, so equal vectors
// share one group while reversed vectors get separate groups and keep their
// own positional flow selection.
func buildImageV2(router neighbor.RouterID, generation uint64, source lsdb.Revision,
	watermarks []lsdb.Watermark, install Summary, routes []route.Candidate) ImageV2 {
	img := ImageV2{
		Version: 2, Router: router, Generation: generation, Source: source,
		Watermarks: slices.Clone(watermarks), HashVersion: HashV2, Install: install,
		Groups: make([]GroupV2, 0), Routes: make([]RouteV2, 0, len(routes)),
	}
	index := make(map[string]uint32)
	for _, c := range routes {
		row := RouteV2{Prefix: c.Prefix, Local: c.Local, Metric: c.Metric, Origins: slices.Clone(c.Origins)}
		if !c.Local {
			key := groupKey(c.NextHops)
			id, ok := index[key]
			if !ok {
				id = uint32(len(img.Groups)) + 1
				index[key] = id
				img.Groups = append(img.Groups, GroupV2{ID: id, Members: slices.Clone(c.NextHops)})
			}
			row.GroupID = id
		}
		img.Routes = append(img.Routes, row)
	}
	return img
}

// groupKey renders an ordered member vector as a comparable key. Router IDs are
// length-prefixed so adjacent members can never blur together.
func groupKey(members []neighbor.RouterID) string {
	buf := make([]byte, 0, len(members)*8)
	for _, m := range members {
		var size [8]byte
		n := len(m)
		for i := 0; i < 8; i++ {
			size[7-i] = byte(n >> (8 * i))
		}
		buf = append(buf, size[:]...)
		buf = append(buf, m...)
	}
	return string(buf)
}

// Candidate expands a v2 route back into its canonical v1 candidate form,
// resolving the shared group's ordered members inline.
func (r RouteV2) Candidate(groups map[uint32]GroupV2) (route.Candidate, bool) {
	c := route.Candidate{Prefix: r.Prefix, Local: r.Local, Metric: r.Metric, Origins: slices.Clone(r.Origins)}
	if r.Local {
		return c, true
	}
	g, ok := groups[r.GroupID]
	if !ok {
		return route.Candidate{}, false
	}
	c.NextHops = slices.Clone(g.Members)
	return c, true
}
