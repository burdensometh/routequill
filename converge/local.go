package converge

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"

	"routequill/lsdb"
	"routequill/neighbor"
)

const localFile = "local-v1.json"

type LocalLink struct {
	Peer    neighbor.RouterID `json:"peer"`
	Link    neighbor.LinkID   `json:"link,omitempty"`
	Cost    uint32            `json:"cost"`
	Enabled bool              `json:"enabled"`
}

type LocalState struct {
	Version     int               `json:"version"`
	Router      neighbor.RouterID `json:"router"`
	Incarnation uint64            `json:"incarnation"`
	Links       []LocalLink       `json:"links"`
	Prefixes    []neighbor.Prefix `json:"prefixes"`
}

func loadLocal(path string, router neighbor.Router, costs map[neighbor.LinkKey]uint32) (*LocalState, error) {
	state := LocalState{Version: 1, Router: router.ID, Prefixes: router.Prefixes}
	keys := make([]neighbor.LinkKey, 0, len(costs))
	for key := range costs {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b neighbor.LinkKey) int {
		if a.Peer != b.Peer {
			return orderID(a.Peer, b.Peer)
		}
		return neighbor.CompareLinkIDs(a.Link, b.Link)
	})
	for _, key := range keys {
		state.Links = append(state.Links, LocalLink{Peer: key.Peer, Link: key.Link, Cost: costs[key], Enabled: true})
	}
	file, err := os.Open(path)
	switch {
	case err == nil:
		decodeErr := neighbor.DecodeJSON(file, 16<<20, &state)
		file.Close()
		if decodeErr != nil {
			return nil, fmt.Errorf("local router state: %w", decodeErr)
		}
	case errors.Is(err, os.ErrNotExist):
	default:
		return nil, err
	}
	if err := validateLocal(state, router.ID, costs); err != nil {
		return nil, err
	}
	slices.SortFunc(state.Links, func(a, b LocalLink) int {
		if a.Peer != b.Peer {
			return orderID(a.Peer, b.Peer)
		}
		return neighbor.CompareLinkIDs(a.Link, b.Link)
	})
	orderPrefixes(state.Prefixes)
	return &state, nil
}

func validateLocal(s LocalState, root neighbor.RouterID, allowed map[neighbor.LinkKey]uint32) error {
	if s.Version != 1 || s.Router != root || len(s.Links) != len(allowed) ||
		len(s.Prefixes) > neighbor.MaxPrefixes {
		return fmt.Errorf("local state has wrong router or topology links")
	}
	seen := make(map[neighbor.LinkKey]bool)
	for _, l := range s.Links {
		key := neighbor.LinkKey{Peer: l.Peer, Link: l.Link}
		_, ok := allowed[key]
		if !ok || l.Cost == 0 || seen[key] {
			return fmt.Errorf("invalid local peer %s", l.Peer)
		}
		seen[key] = true
	}
	nets := make(map[netip.Prefix]bool)
	for _, n := range s.Prefixes {
		if err := n.Validate(); err != nil {
			return err
		}
		if nets[n.Network] {
			return fmt.Errorf("repeated local prefix %s", n.Network)
		}
		nets[n.Network] = true
	}
	return nil
}

func orderID(a, b neighbor.RouterID) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func orderPrefixes(p []neighbor.Prefix) {
	slices.SortFunc(p, func(a, b neighbor.Prefix) int {
		if order := a.Network.Addr().Compare(b.Network.Addr()); order != 0 {
			return order
		}
		return a.Network.Bits() - b.Network.Bits()
	})
}

func (s *LocalState) contains(a netip.Addr) bool {
	for _, p := range s.Prefixes {
		if p.Network.Contains(a) {
			return true
		}
	}
	return false
}

func (s *LocalState) clone() *LocalState {
	out := *s
	out.Links = slices.Clone(s.Links)
	out.Prefixes = slices.Clone(s.Prefixes)
	return &out
}

type LocalChange struct {
	Action  string            `json:"action"`
	Peer    neighbor.RouterID `json:"peer,omitempty"`
	Link    neighbor.LinkID   `json:"link,omitempty"`
	Network netip.Prefix      `json:"network,omitempty"`
	Cost    uint32            `json:"cost,omitempty"`
}

func stageChange(s *LocalState, e LocalChange) (*LocalState, bool, error) {
	next := s.clone()
	switch e.Action {
	case "up", "down", "cost":
		idx := slices.IndexFunc(next.Links, func(l LocalLink) bool { return l.Peer == e.Peer && l.Link == e.Link })
		if idx < 0 {
			return nil, false, fmt.Errorf("%s has no link %q", e.Peer, e.Link)
		}
		l := &next.Links[idx]
		switch e.Action {
		case "up":
			l.Enabled = true
		case "down":
			l.Enabled = false
		case "cost":
			if e.Cost == 0 {
				return nil, false, fmt.Errorf("link cost must be positive")
			}
			l.Cost = e.Cost
		}
		return next, *l != s.Links[idx], nil
	case "announce", "withdraw":
		p := neighbor.Prefix{Network: e.Network, Cost: e.Cost}
		if err := p.Validate(); err != nil {
			return nil, false, err
		}
		idx := slices.IndexFunc(next.Prefixes, func(r neighbor.Prefix) bool { return r.Network == p.Network })
		if e.Action == "withdraw" {
			if idx < 0 {
				return next, false, nil
			}
			next.Prefixes = slices.Delete(next.Prefixes, idx, idx+1)
		} else if idx < 0 {
			if len(next.Prefixes) >= neighbor.MaxPrefixes {
				return nil, false, fmt.Errorf("local prefix capacity reached")
			}
			next.Prefixes = append(next.Prefixes, p)
			orderPrefixes(next.Prefixes)
		} else {
			if next.Prefixes[idx] == p {
				return next, false, nil
			}
			next.Prefixes[idx] = p
		}
		return next, true, nil
	default:
		return nil, false, fmt.Errorf("unrecognized local action %q", e.Action)
	}
}

func initializeLocal(dir string, r neighbor.Router, costs map[neighbor.LinkKey]uint32, db *lsdb.Database) (*LocalState, error) {
	path := filepath.Join(dir, localFile)
	state, err := loadLocal(path, r, costs)
	if err != nil {
		return nil, err
	}
	if previous, ok := db.Watermark(r.ID); ok {
		state.Incarnation = max(previous.Version.Incarnation, state.Incarnation)
	}
	if state.Incarnation == ^uint64(0) {
		return nil, fmt.Errorf("router incarnation exhausted")
	}
	state.Incarnation++
	if _, err := lsdb.ReplaceJSON(path, nil, state); err != nil {
		return nil, fmt.Errorf("reserve local incarnation: %w", err)
	}
	return state, nil
}
