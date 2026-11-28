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
	Groups      []Group           `json:"groups,omitempty"`
	Digest      string            `json:"sha256"`
}

type Snapshot struct {
	image  ImageV1
	routes map[netip.Prefix]route.Candidate
}

func (s *Snapshot) Generation() uint64 {
	if s == nil {
		return 0
	}
	return s.image.Generation
}

func (s *Snapshot) Source() lsdb.Revision {
	if s == nil {
		return lsdb.Revision{}
	}
	return s.image.Source
}

func (s *Snapshot) Digest() string {
	if s == nil {
		return ""
	}
	return s.image.Digest
}

func (s *Snapshot) Count() int {
	if s == nil {
		return 0
	}
	return len(s.image.Routes)
}

func (s *Snapshot) Image() ImageV1 {
	if s == nil {
		return ImageV1{}
	}
	value := s.image
	value.Watermarks = slices.Clone(value.Watermarks)
	value.Routes = slices.Clone(value.Routes)
	for i, c := range value.Routes {
		value.Routes[i] = route.CloneCandidate(c)
	}
	value.Groups = slices.Clone(value.Groups)
	for i, g := range value.Groups {
		value.Groups[i].Covered = slices.Clone(g.Covered)
	}
	return value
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
	result := Decision{Router: s.image.Router, Generation: s.image.Generation, Signature: s.image.Source.Signature}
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
	for i, w := range img.Watermarks {
		if !w.Origin.Valid() || !w.Version.Valid() || !validDigest(w.Digest) ||
			(i > 0 && img.Watermarks[i-1].Origin >= w.Origin) {
			return nil, fmt.Errorf("invalid source vector at %d", i+1)
		}
	}
	source, err := digestJSON(img.Watermarks)
	if err != nil || source != img.Source.Signature {
		return nil, fmt.Errorf("source vector checksum mismatch")
	}
	set := make(map[netip.Prefix]route.Candidate, len(img.Routes))
	for i, c := range img.Routes {
		if err := validateCandidate(c, img.Router); err != nil {
			return nil, fmt.Errorf("installed route %d: %w", i+1, err)
		}
		if i > 0 && route.ComparePrefix(img.Routes[i-1].Prefix, c.Prefix) >= 0 {
			return nil, fmt.Errorf("installed prefixes must be unique and canonical order")
		}
		set[c.Prefix] = c
	}
	if err := validateGroups(img.Groups, set); err != nil {
		return nil, err
	}
	sum, err := checkDigest(img)
	if err != nil || sum != img.Digest {
		return nil, fmt.Errorf("installed image checksum mismatch")
	}
	return &Snapshot{image: img, routes: set}, nil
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

func validateGroups(groups []Group, routes map[netip.Prefix]route.Candidate) error {
	if len(groups) > neighbor.MaxPrefixes {
		return fmt.Errorf("excessive installed groups")
	}
	for i, g := range groups {
		if err := (neighbor.Prefix{Network: g.Summary}).Validate(); err != nil {
			return fmt.Errorf("installed group %d: %w", i+1, err)
		}
		if _, ok := routes[g.Summary]; !ok {
			return fmt.Errorf("installed group %d summary is not an installed route", i+1)
		}
		if i > 0 && route.ComparePrefix(groups[i-1].Summary, g.Summary) >= 0 {
			return fmt.Errorf("installed groups must be unique and canonical order")
		}
		if len(g.Covered) == 0 || len(g.Covered) > neighbor.MaxPrefixes {
			return fmt.Errorf("installed group %d has invalid coverage", i+1)
		}
		for j, p := range g.Covered {
			if err := (neighbor.Prefix{Network: p}).Validate(); err != nil {
				return fmt.Errorf("installed group %d covered %d: %w", i+1, j+1, err)
			}
			if p.Bits() <= g.Summary.Bits() || !g.Summary.Contains(p.Addr()) {
				return fmt.Errorf("installed group %d covers a prefix outside the summary", i+1)
			}
			if j > 0 && route.ComparePrefix(g.Covered[j-1], p) >= 0 {
				return fmt.Errorf("installed group %d coverage must be unique and canonical order", i+1)
			}
			if _, ok := routes[p]; ok {
				return fmt.Errorf("installed group %d covers an installed route", i+1)
			}
		}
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
