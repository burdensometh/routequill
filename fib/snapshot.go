package fib

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

type Decision struct {
	Router     neighbor.RouterID   `json:"router"`
	Generation uint64              `json:"generation"`
	Signature  string              `json:"source_signature,omitempty"`
	Found      bool                `json:"found"`
	Prefix     netip.Prefix        `json:"prefix,omitempty"`
	Local      bool                `json:"local"`
	Metric     uint64              `json:"metric,omitempty"`
	NextHop    neighbor.RouterID   `json:"next_hop,omitempty"`
	Origins    []neighbor.RouterID `json:"origins,omitempty"`
}

type ImageV1 struct {
	Version     int               `json:"version"`
	Router      neighbor.RouterID `json:"router"`
	Generation  uint64            `json:"generation"`
	Source      lsdb.Revision     `json:"source_revision"`
	Watermarks  []lsdb.Watermark  `json:"source_vector"`
	HashVersion int               `json:"hash_version"`
	Install     Summary           `json:"install"`
	Routes      []route.Candidate `json:"routes"`
	Digest      string            `json:"sha256"`
}

type Snapshot struct {
	version    int
	image      ImageV1
	imageV2    ImageV2
	routes     map[netip.Prefix]route.Candidate
	candidates []route.Candidate
	groups     map[uint32]GroupV2
	refs       map[uint32]int
}

func (s *Snapshot) Version() int {
	if s == nil {
		return 0
	}
	return s.version
}

func (s *Snapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.header().Generation
}

func (s *Snapshot) Source() lsdb.Revision {
	if s == nil {
		return lsdb.Revision{}
	}
	return s.header().Source
}

func (s *Snapshot) Digest() string {
	if s == nil {
		return ""
	}
	return s.header().Digest
}

// nativeDigest is the digest stored in the image's own on-disk layout. It is
// the identity receipts carry across no-change commits, unlike the v1 logical
// view in Image(), whose digest is recomputed over the expanded inline bytes.
func (s *Snapshot) nativeDigest() string {
	if s == nil {
		return ""
	}
	if s.version == 2 {
		return s.imageV2.Digest
	}
	return s.image.Digest
}

func (s *Snapshot) Count() int {
	if s == nil {
		return 0
	}
	return len(s.candidates)
}

// header returns the installed image header regardless of its on-disk version.
func (s *Snapshot) header() imageHeader {
	if s.version == 2 {
		h := imageHeader{Version: s.imageV2.Version, Router: s.imageV2.Router, Generation: s.imageV2.Generation,
			Source: s.imageV2.Source, Watermarks: s.imageV2.Watermarks, HashVersion: s.imageV2.HashVersion,
			Install: s.imageV2.Install, Digest: s.imageV2.Digest}
		return h
	}
	return imageHeader{Version: s.image.Version, Router: s.image.Router, Generation: s.image.Generation,
		Source: s.image.Source, Watermarks: s.image.Watermarks, HashVersion: s.image.HashVersion,
		Install: s.image.Install, Digest: s.image.Digest}
}

type imageHeader struct {
	Version     int
	Router      neighbor.RouterID
	Generation  uint64
	Source      lsdb.Revision
	Watermarks  []lsdb.Watermark
	HashVersion int
	Install     Summary
	Digest      string
}

func (s *Snapshot) Image() ImageV1 {
	if s == nil {
		return ImageV1{}
	}
	if s.version != 2 {
		value := s.image
		value.Watermarks = slices.Clone(value.Watermarks)
		value.Routes = cloneCandidates(value.Routes)
		return value
	}
	// A v2 image exposes the same logical v1 candidate view with shared groups
	// expanded inline, so existing readers and comparisons stay version-agnostic.
	// The digest is recomputed over the v1 canonical bytes: a v2 digest would not
	// validate this independently restorable inline image.
	h := s.imageV2
	value := ImageV1{Version: 1, Router: h.Router, Generation: h.Generation, Source: h.Source,
		Watermarks: slices.Clone(h.Watermarks), HashVersion: HashV1, Install: h.Install,
		Routes: cloneCandidates(s.candidates)}
	if digest, err := checkDigest(value); err == nil {
		value.Digest = digest
	}
	return value
}

// ImageV2 returns the native group-referenced image. A v1 snapshot is converted
// on demand so callers can inspect groups even before the first v2 publication.
func (s *Snapshot) ImageV2() ImageV2 {
	if s == nil {
		return ImageV2{}
	}
	if s.version == 2 {
		value := s.imageV2
		value.Watermarks = slices.Clone(value.Watermarks)
		value.Groups = cloneGroups(value.Groups)
		value.Routes = cloneRoutesV2(value.Routes)
		return value
	}
	return buildImageV2(s.image.Router, s.image.Generation, s.image.Source, s.image.Watermarks,
		s.image.Install, s.image.Routes)
}

// Groups returns the installed shared first-hop groups in canonical ID order.
func (s *Snapshot) Groups() []GroupV2 {
	if s == nil {
		return nil
	}
	rows := make([]GroupV2, 0, len(s.groups))
	for id := uint32(1); int(id) <= len(s.groups); id++ {
		g := s.groups[id]
		rows = append(rows, GroupV2{ID: g.ID, Members: slices.Clone(g.Members)})
	}
	return rows
}

// GroupRefs reports how many installed routes reference the group. It is the
// read-side view of group reference counting: a shared group survives while any
// prefix still points at it and disappears with its last user.
func (s *Snapshot) GroupRefs(id uint32) (int, bool) {
	if s == nil {
		return 0, false
	}
	n, ok := s.refs[id]
	return n, ok
}

func cloneCandidates(rows []route.Candidate) []route.Candidate {
	out := slices.Clone(rows)
	for i, c := range out {
		out[i] = route.CloneCandidate(c)
	}
	return out
}

func cloneGroups(rows []GroupV2) []GroupV2 {
	out := slices.Clone(rows)
	for i, g := range out {
		out[i].Members = slices.Clone(g.Members)
	}
	return out
}

func cloneRoutesV2(rows []RouteV2) []RouteV2 {
	out := slices.Clone(rows)
	for i, r := range out {
		out[i].Origins = slices.Clone(r.Origins)
	}
	return out
}

func (s *Snapshot) Exact(p netip.Prefix) (route.Candidate, bool) {
	if s == nil {
		return route.Candidate{}, false
	}
	c, ok := s.routes[p.Masked()]
	return route.CloneCandidate(c), ok
}

func (s *Snapshot) Lookup(f Flow) (Decision, error) {
	f, err := f.Normalize()
	if err != nil {
		return Decision{}, err
	}
	if s == nil {
		return Decision{}, nil
	}
	h := s.header()
	result := Decision{Router: h.Router, Generation: h.Generation, Signature: h.Source.Signature}
	for bits := f.Destination.BitLen(); bits >= 0; bits-- {
		p := netip.PrefixFrom(f.Destination, bits).Masked()
		c, found := s.routes[p]
		if !found {
			continue
		}
		result.Found = true
		result.Prefix = p
		result.Local = c.Local
		result.Metric = c.Metric
		result.Origins = slices.Clone(c.Origins)
		if !c.Local {
			// The group's ordered members are the exact v1 vector, so the same
			// flow selects the same member before and after the v2 migration.
			result.NextHop = c.NextHops[flowGroup(f, len(c.NextHops))]
		}
		return result, nil
	}
	return result, nil
}

func snapshot(img ImageV1) (*Snapshot, error) {
	if img.Version != 1 || !img.Router.Valid() || img.Generation == 0 ||
		img.HashVersion != HashV1 || img.Source.Signature == "" || len(img.Routes) > neighbor.MaxPrefixes ||
		len(img.Watermarks) > neighbor.MaxRouters {
		return nil, fmt.Errorf("invalid installed image header")
	}
	if err := validateInstall(img.Install, len(img.Routes)); err != nil {
		return nil, err
	}
	if !validDigest(img.Source.Signature) || !validDigest(img.Source.GraphHash) || !validDigest(img.Source.PrefixHash) {
		return nil, fmt.Errorf("invalid source revision signature")
	}
	if err := validateWatermarks(img.Watermarks, img.Source.Signature); err != nil {
		return nil, err
	}
	set := make(map[netip.Prefix]route.Candidate, len(img.Routes))
	candidates := make([]route.Candidate, 0, len(img.Routes))
	for i, c := range img.Routes {
		if err := validateCandidate(c, img.Router); err != nil {
			return nil, fmt.Errorf("installed route %d: %w", i+1, err)
		}
		if i > 0 && route.ComparePrefix(img.Routes[i-1].Prefix, c.Prefix) >= 0 {
			return nil, fmt.Errorf("installed prefixes must be unique and canonical order")
		}
		set[c.Prefix] = c
		candidates = append(candidates, c)
	}
	sum, err := checkDigest(img)
	if err != nil || sum != img.Digest {
		return nil, fmt.Errorf("installed image checksum mismatch")
	}
	return &Snapshot{version: 1, image: img, routes: set, candidates: candidates}, nil
}

func validateInstall(summary Summary, rows int) error {
	if summary.Added < 0 || summary.Changed < 0 || summary.Removed < 0 ||
		summary.Added > rows || summary.Changed > rows-summary.Added ||
		summary.Removed > neighbor.MaxPrefixes || summary.NoChange {
		return fmt.Errorf("invalid install summary")
	}
	if summary.MetadataOnly && summary.Added+summary.Changed+summary.Removed != 0 {
		return fmt.Errorf("metadata-only summary has route changes")
	}
	return nil
}

func validateCandidate(c route.Candidate, root neighbor.RouterID) error {
	if err := (neighbor.Prefix{Network: c.Prefix}).Validate(); err != nil {
		return err
	}
	if len(c.Origins) == 0 || len(c.Origins) > neighbor.MaxRouters || len(c.NextHops) > neighbor.MaxRouters {
		return fmt.Errorf("missing or excessive route sources")
	}
	for i, id := range c.Origins {
		if !id.Valid() || (i > 0 && c.Origins[i-1] >= id) {
			return fmt.Errorf("invalid or repeated origin")
		}
	}
	if c.Local {
		if len(c.Origins) != 1 || c.Origins[0] != root || len(c.NextHops) != 0 {
			return fmt.Errorf("local route must deliver at its own router")
		}
		return nil
	}
	if len(c.NextHops) == 0 || slices.Contains(c.Origins, root) {
		return fmt.Errorf("remote route requires next hops and remote sources")
	}
	seen := make(map[neighbor.RouterID]struct{}, len(c.NextHops))
	for _, hop := range c.NextHops {
		_, repeat := seen[hop]
		if !hop.Valid() || repeat || hop == root {
			return fmt.Errorf("invalid, cyclic or repeated first hop")
		}
		seen[hop] = struct{}{}
	}
	return nil
}

func checkDigest(img ImageV1) (string, error) {
	img.Digest = ""
	return digestJSON(img)
}

func digestJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func validDigest(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == s
}
