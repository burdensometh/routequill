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
	Cost    uint32            `json:"cost"`
	Enabled bool              `json:"enabled"`
}

type LocalState struct {
	Version      int               `json:"version"`
	Router       neighbor.RouterID `json:"router"`
	Incarnation  uint64            `json:"incarnation"`
	Links        []LocalLink       `json:"links"`
	Prefixes     []neighbor.Prefix `json:"prefixes"`
	Terminations []netip.Prefix    `json:"terminations,omitempty"`
}

func loadLocal(path string, router neighbor.Router, costs map[neighbor.RouterID]uint32) (*LocalState, error) {
	state := LocalState{Version: 1, Router: router.ID, Prefixes: router.Prefixes}
	for id, cost := range costs {
		state.Links = append(state.Links, LocalLink{Peer: id, Cost: cost, Enabled: true})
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
	slices.SortFunc(state.Links, func(a, b LocalLink) int { return orderID(a.Peer, b.Peer) })
	orderPrefixes(state.Prefixes)
	orderNetworks(state.Terminations)
	return &state, nil
}

func validateLocal(s LocalState, root neighbor.RouterID, allowed map[neighbor.RouterID]uint32) error {
	if s.Version != 1 || s.Router != root || len(s.Links) != len(allowed) ||
		len(s.Prefixes) > neighbor.MaxPrefixes {
		return fmt.Errorf("local state has wrong router or topology links")
	}
	seen := make(map[neighbor.RouterID]bool)
	for _, l := range s.Links {
		_, ok := allowed[l.Peer]
		if !ok || l.Cost == 0 || seen[l.Peer] {
			return fmt.Errorf("invalid local peer %s", l.Peer)
		}
		seen[l.Peer] = true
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
	if len(s.Terminations) > neighbor.MaxPrefixes {
		return fmt.Errorf("too many local terminations")
	}
	ends := make(map[netip.Prefix]bool)
	for _, t := range s.Terminations {
		if err := (neighbor.Prefix{Network: t}).Validate(); err != nil {
			return fmt.Errorf("invalid local termination: %w", err)
		}
		if ends[t] {
			return fmt.Errorf("repeated local termination %s", t)
		}
		ends[t] = true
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

func orderNetworks(p []netip.Prefix) {
	slices.SortFunc(p, func(a, b netip.Prefix) int {
		if order := a.Addr().Compare(b.Addr()); order != 0 {
			return order
		}
		return a.Bits() - b.Bits()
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
	out.Terminations = slices.Clone(s.Terminations)
	return &out
}

type LocalChange struct {
	Action  string            `json:"action"`
	Peer    neighbor.RouterID `json:"peer,omitempty"`
	Network netip.Prefix      `json:"network,omitempty"`
	Cost    uint32            `json:"cost,omitempty"`
}

func stageChange(s *LocalState, e LocalChange) (*LocalState, bool, error) {
	next := s.clone()
	switch e.Action {
	case "up", "down", "cost":
		idx := slices.IndexFunc(next.Links, func(l LocalLink) bool { return l.Peer == e.Peer })
		if idx < 0 {
			return nil, false, fmt.Errorf("%s is not adjacent", e.Peer)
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
	case "terminate", "unterminate":
		p := neighbor.Prefix{Network: e.Network}
		if err := p.Validate(); err != nil {
			return nil, false, err
		}
		idx := slices.IndexFunc(next.Terminations, func(t netip.Prefix) bool { return t == p.Network })
		if e.Action == "unterminate" {
			if idx < 0 {
				return next, false, nil
			}
			next.Terminations = slices.Delete(next.Terminations, idx, idx+1)
		} else if idx < 0 {
			if len(next.Terminations) >= neighbor.MaxPrefixes {
				return nil, false, fmt.Errorf("local termination capacity reached")
			}
			next.Terminations = append(next.Terminations, p.Network)
			orderNetworks(next.Terminations)
		} else {
			return next, false, nil
		}
		return next, true, nil
	default:
		return nil, false, fmt.Errorf("unrecognized local action %q", e.Action)
	}
}

func initializeLocal(dir string, r neighbor.Router, costs map[neighbor.RouterID]uint32, db *lsdb.Database) (*LocalState, error) {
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
