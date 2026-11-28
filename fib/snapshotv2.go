package fib

import (
	"fmt"
	"net/netip"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

// snapshotV2 validates a v2 image and expands it into the canonical candidate
// view used by lookups and comparisons. Group references are resolved exactly
// once here, so the read path never chases a dangling reference.
func snapshotV2(img ImageV2) (*Snapshot, error) {
	if img.Version != 2 || !img.Router.Valid() || img.Generation == 0 ||
		img.HashVersion != HashV2 || img.Source.Signature == "" || len(img.Routes) > neighbor.MaxPrefixes ||
		len(img.Watermarks) > neighbor.MaxRouters || len(img.Groups) > neighbor.MaxPrefixes {
		return nil, fmt.Errorf("invalid installed v2 image header")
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
	groups, err := validateGroups(img.Groups, img.Router)
	if err != nil {
		return nil, err
	}
	candidates := make([]route.Candidate, 0, len(img.Routes))
	set := make(map[netip.Prefix]route.Candidate, len(img.Routes))
	refs := make(map[uint32]int, len(img.Groups))
	groupKeys := make(map[uint32]string, len(img.Groups))
	for i, r := range img.Routes {
		if i > 0 && route.ComparePrefix(img.Routes[i-1].Prefix, r.Prefix) >= 0 {
			return nil, fmt.Errorf("installed v2 prefixes must be unique and canonical order")
		}
		c, ok := r.Candidate(groups)
		if !ok {
			return nil, fmt.Errorf("installed v2 route %d references unknown group %d", i+1, r.GroupID)
		}
		if err := validateCandidate(c, img.Router); err != nil {
			return nil, fmt.Errorf("installed v2 route %d: %w", i+1, err)
		}
		if r.Local != c.Local || r.GroupID != 0 && c.Local {
			return nil, fmt.Errorf("installed v2 route %d has an inconsistent group reference", i+1)
		}
		if !r.Local {
			// Every route sharing a group must resolve to the same ordered
			// vector; reversed member orders must reference separate groups.
			key := groupKey(c.NextHops)
			if existing, dup := groupKeys[r.GroupID]; dup && existing != key {
				return nil, fmt.Errorf("installed v2 group %d mixes different ordered member vectors", r.GroupID)
			}
			groupKeys[r.GroupID] = key
			refs[r.GroupID]++
		}
		candidates = append(candidates, c)
		set[c.Prefix] = c
	}
	// Every published group must be referenced, and references must match the
	// shared group's actual reuse. Withdrawing the last user removes the group;
	// withdrawing one of several users leaves the group in place for the rest.
	for _, g := range img.Groups {
		if refs[g.ID] == 0 {
			return nil, fmt.Errorf("installed v2 group %d is not referenced by any route", g.ID)
		}
	}
	sum, err := checkDigestV2(img)
	if err != nil || sum != img.Digest {
		return nil, fmt.Errorf("installed v2 image checksum mismatch")
	}
	return &Snapshot{version: 2, imageV2: img, routes: set, candidates: candidates,
		groups: groups, refs: refs}, nil
}

func validateWatermarks(watermarks []lsdb.Watermark, signature string) error {
	for i, w := range watermarks {
		if !w.Origin.Valid() || !w.Version.Valid() || !validDigest(w.Digest) ||
			(i > 0 && watermarks[i-1].Origin >= w.Origin) {
			return fmt.Errorf("invalid source vector at %d", i+1)
		}
	}
	source, err := digestJSON(watermarks)
	if err != nil || source != signature {
		return fmt.Errorf("source vector checksum mismatch")
	}
	return nil
}

// validateGroups enforces dense, canonical group IDs and validates each ordered
// member vector. Two vectors that differ only by member order both validate as
// separate groups rather than collapsing into one.
func validateGroups(rows []GroupV2, root neighbor.RouterID) (map[uint32]GroupV2, error) {
	groups := make(map[uint32]GroupV2, len(rows))
	seen := make(map[string]struct{}, len(rows))
	for i, g := range rows {
		if g.ID != uint32(i)+1 {
			return nil, fmt.Errorf("v2 group IDs must be dense and start at 1, found %d at position %d", g.ID, i+1)
		}
		if len(g.Members) == 0 || len(g.Members) > neighbor.MaxRouters {
			return nil, fmt.Errorf("v2 group %d is empty or oversized", g.ID)
		}
		memberSeen := make(map[neighbor.RouterID]struct{}, len(g.Members))
		for _, hop := range g.Members {
			if _, repeat := memberSeen[hop]; !hop.Valid() || repeat || hop == root {
				return nil, fmt.Errorf("v2 group %d has an invalid, cyclic or repeated first hop", g.ID)
			}
			memberSeen[hop] = struct{}{}
		}
		key := groupKey(g.Members)
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("v2 group %d duplicates an existing ordered member vector", g.ID)
		}
		seen[key] = struct{}{}
		groups[g.ID] = GroupV2{ID: g.ID, Members: slices.Clone(g.Members)}
	}
	return groups, nil
}

func checkDigestV2(img ImageV2) (string, error) {
	img.Digest = ""
	return digestJSON(img)
}
