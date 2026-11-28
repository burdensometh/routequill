package neighbor

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"os"
	"slices"
	"strings"
	"time"
)

type RouterID string

// LinkID names one adjacency between a router pair. Parallel configured links
// have distinct identities; the empty identity is the single implicit link of a
// topology that predates named links.
type LinkID string

const (
	MaxRouters  = 2048
	MaxLinks    = 4096
	MaxPrefixes = 150000
)

func (id RouterID) Valid() bool {
	if len(id) == 0 || len(id) > 16 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// Valid reports whether the identity can be carried by a topology file or a
// greeting. An empty identity is the implicit single link.
func (id LinkID) Valid() bool {
	if len(id) > 16 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// CompareLinkIDs orders link identities so that every router derives the same
// identity for a pair when a topology names only one side of a parallel link.
func CompareLinkIDs(a, b LinkID) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// LinkKey identifies one local adjacency session.
type LinkKey struct {
	Peer RouterID
	Link LinkID
}

func orderKey(a, b LinkKey) int {
	if a.Peer < b.Peer {
		return -1
	}
	if a.Peer > b.Peer {
		return 1
	}
	switch {
	case a.Link < b.Link:
		return -1
	case a.Link > b.Link:
		return 1
	default:
		return 0
	}
}

type Prefix struct {
	Network netip.Prefix `json:"network"`
	Cost    uint32       `json:"cost"`
}

func ParseNetwork(raw string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(raw)
	if err != nil || p.Addr().Is4In6() || p.Addr().Zone() != "" {
		return netip.Prefix{}, fmt.Errorf("invalid IPv4 or IPv6 prefix %q", raw)
	}
	return p.Masked(), nil
}

func (p Prefix) Validate() error {
	if !p.Network.IsValid() || p.Network.Addr().Is4In6() || p.Network.Masked() != p.Network {
		return fmt.Errorf("prefix %s must be canonical IPv4 or IPv6", p.Network)
	}
	return nil
}

type Router struct {
	ID       RouterID `json:"id"`
	Prefixes []Prefix `json:"prefixes"`
}

type Link struct {
	ID   LinkID   `json:"id,omitempty"`
	A    RouterID `json:"a"`
	B    RouterID `json:"b"`
	AToB uint32   `json:"a_to_b"`
	BToA uint32   `json:"b_to_a"`
}

type Config struct {
	Version    int      `json:"version"`
	HelloMS    int      `json:"hello_ms"`
	HoldMS     int      `json:"hold_ms"`
	RefreshMS  int      `json:"refresh_ms"`
	LifetimeMS int      `json:"lifetime_ms"`
	Routers    []Router `json:"routers"`
	Links      []Link   `json:"links"`
}

func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	var c Config
	if err := DecodeJSON(f, 32<<20, &c); err != nil {
		return Config{}, fmt.Errorf("read topology: %w", err)
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) Validate() error {
	if c.Version != 1 {
		return fmt.Errorf("unsupported topology version %d", c.Version)
	}
	if c.HelloMS < 20 || c.HelloMS > 10_000 || c.HoldMS < 3*c.HelloMS || c.HoldMS > 60_000 {
		return fmt.Errorf("hold_ms must cover at least three valid hello intervals")
	}
	if c.RefreshMS < c.HelloMS || c.RefreshMS > 1_200_000 ||
		c.LifetimeMS < 3*c.RefreshMS || c.LifetimeMS > 3_600_000 {
		return fmt.Errorf("lifetime_ms must cover at least three refresh intervals")
	}
	if len(c.Routers) == 0 || len(c.Routers) > MaxRouters || len(c.Links) > MaxLinks {
		return fmt.Errorf("invalid topology size")
	}
	ids := make(map[RouterID]bool, len(c.Routers))
	total := 0
	for _, r := range c.Routers {
		if !r.ID.Valid() || ids[r.ID] {
			return fmt.Errorf("invalid or repeated router %q", r.ID)
		}
		ids[r.ID] = true
		seen := make(map[netip.Prefix]bool, len(r.Prefixes))
		total += len(r.Prefixes)
		for _, p := range r.Prefixes {
			if err := p.Validate(); err != nil {
				return fmt.Errorf("router %s: %w", r.ID, err)
			}
			if seen[p.Network] {
				return fmt.Errorf("router %s repeats prefix %s", r.ID, p.Network)
			}
			seen[p.Network] = true
		}
	}
	if total > MaxPrefixes {
		return fmt.Errorf("topology has %d prefixes, limit %d", total, MaxPrefixes)
	}
	seen := make(map[pairLink]bool, len(c.Links))
	pairs := make(map[[2]RouterID]int, len(c.Links))
	for _, l := range c.Links {
		pairs[[2]RouterID{min(l.A, l.B), max(l.A, l.B)}]++
	}
	for _, l := range c.Links {
		pair := [2]RouterID{min(l.A, l.B), max(l.A, l.B)}
		if !ids[l.A] || !ids[l.B] || l.A == l.B || l.AToB == 0 || l.BToA == 0 || !l.ID.Valid() {
			return fmt.Errorf("invalid link %s–%s", l.A, l.B)
		}
		// A second adjacency between the same routers needs its own identity so
		// that both ends can refer to exactly the same link.
		if pairs[pair] > 1 && l.ID == "" {
			return fmt.Errorf("parallel link %s–%s requires an identity", l.A, l.B)
		}
		key := pairLink{pair: pair, id: l.ID}
		if seen[key] {
			return fmt.Errorf("invalid or repeated link %s–%s", l.A, l.B)
		}
		seen[key] = true
	}
	return nil
}

type pairLink struct {
	pair [2]RouterID
	id   LinkID
}

func (c Config) Router(id RouterID) (Router, bool) {
	for _, r := range c.Routers {
		if r.ID == id {
			r.Prefixes = slices.Clone(r.Prefixes)
			return r, true
		}
	}
	return Router{}, false
}

// Adjacent returns the configured cost of every link leaving id, keyed by the
// link's identity. A topology with a single link between two routers keeps the
// implicit empty identity.
func (c Config) Adjacent(id RouterID) map[LinkKey]uint32 {
	out := make(map[LinkKey]uint32)
	for _, l := range c.Links {
		switch id {
		case l.A:
			out[LinkKey{Peer: l.B, Link: l.ID}] = l.AToB
		case l.B:
			out[LinkKey{Peer: l.A, Link: l.ID}] = l.BToA
		}
	}
	return out
}

func (c Config) HelloEvery() time.Duration { return time.Duration(c.HelloMS) * time.Millisecond }
func (c Config) HoldFor() time.Duration    { return time.Duration(c.HoldMS) * time.Millisecond }
func (c Config) RefreshEvery() time.Duration {
	return time.Duration(c.RefreshMS) * time.Millisecond
}

func DecodeJSON(r io.Reader, limit int64, target any) error {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return err
	}
	if int64(len(b)) > limit {
		return fmt.Errorf("JSON exceeds %d bytes", limit)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	var more json.RawMessage
	if err := dec.Decode(&more); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON input")
	}
	return nil
}

func ParseAddress(raw string) (netip.Addr, error) {
	a, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil || a.Zone() != "" {
		return netip.Addr{}, fmt.Errorf("invalid address %q", raw)
	}
	return a.Unmap(), nil
}
