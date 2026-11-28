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
	A    RouterID `json:"a"`
	B    RouterID `json:"b"`
	AToB uint32   `json:"a_to_b"`
	BToA uint32   `json:"b_to_a"`
}

type Config struct {
	Version     int      `json:"version"`
	HelloMS     int      `json:"hello_ms"`
	HoldMS      int      `json:"hold_ms"`
	RetentionMS int      `json:"retention_ms,omitempty"`
	RefreshMS   int      `json:"refresh_ms"`
	LifetimeMS  int      `json:"lifetime_ms"`
	Routers     []Router `json:"routers"`
	Links       []Link   `json:"links"`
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
	if c.RetentionMS != 0 && (c.RetentionMS < c.HoldMS || c.RetentionMS > 600_000) {
		return fmt.Errorf("retention_ms must be zero or between hold_ms and 600000")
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
	seen := make(map[[2]RouterID]bool, len(c.Links))
	for _, l := range c.Links {
		pair := [2]RouterID{min(l.A, l.B), max(l.A, l.B)}
		if !ids[l.A] || !ids[l.B] || l.A == l.B || l.AToB == 0 || l.BToA == 0 || seen[pair] {
			return fmt.Errorf("invalid or repeated link %s–%s", l.A, l.B)
		}
		seen[pair] = true
	}
	return nil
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

func (c Config) Adjacent(id RouterID) map[RouterID]uint32 {
	out := make(map[RouterID]uint32)
	for _, l := range c.Links {
		switch id {
		case l.A:
			out[l.B] = l.AToB
		case l.B:
			out[l.A] = l.BToA
		}
	}
	return out
}

func (c Config) HelloEvery() time.Duration { return time.Duration(c.HelloMS) * time.Millisecond }
func (c Config) HoldFor() time.Duration    { return time.Duration(c.HoldMS) * time.Millisecond }
func (c Config) RetentionFor() time.Duration {
	return time.Duration(c.RetentionMS) * time.Millisecond
}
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
