package lsdb

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"routequill/neighbor"
)

type Version struct {
	Incarnation uint64 `json:"incarnation"`
	Sequence    uint64 `json:"sequence"`
}

func (v Version) Valid() bool { return v.Incarnation != 0 && v.Sequence != 0 }

func (v Version) Compare(other Version) int {
	switch {
	case v.Incarnation < other.Incarnation || (v.Incarnation == other.Incarnation && v.Sequence < other.Sequence):
		return -1
	case v == other:
		return 0
	default:
		return 1
	}
}

type Adjacency struct {
	Peer neighbor.RouterID `json:"peer"`
	Link neighbor.LinkID   `json:"link,omitempty"`
	Cost uint32            `json:"cost"`
}

type Advertisement struct {
	Origin     neighbor.RouterID `json:"origin"`
	Version    Version           `json:"version"`
	ValidForMS int64             `json:"valid_for_ms"`
	Withdraw   bool              `json:"withdraw,omitempty"`
	Links      []Adjacency       `json:"links"`
	Prefixes   []neighbor.Prefix `json:"prefixes"`
}

type Envelope struct {
	Advertisement Advertisement `json:"advertisement"`
	AgeMS         int64         `json:"age_ms"`
}

const maxLifetimeMS = 3_600_000

func normalize(a Advertisement) (Advertisement, error) {
	if !a.Origin.Valid() || !a.Version.Valid() || a.ValidForMS < 1 || a.ValidForMS > maxLifetimeMS {
		return Advertisement{}, fmt.Errorf("invalid origin, version or lifetime in advertisement")
	}
	if len(a.Links) > neighbor.MaxLinks || len(a.Prefixes) > neighbor.MaxPrefixes ||
		(a.Withdraw && (len(a.Links) != 0 || len(a.Prefixes) != 0)) {
		return Advertisement{}, fmt.Errorf("invalid advertisement counts for %s", a.Origin)
	}
	a.Links = slices.Clone(a.Links)
	a.Prefixes = slices.Clone(a.Prefixes)
	slices.SortFunc(a.Links, func(a, b Adjacency) int {
		if a.Peer != b.Peer {
			if a.Peer < b.Peer {
				return -1
			}
			return 1
		}
		return neighbor.CompareLinkIDs(a.Link, b.Link)
	})
	slices.SortFunc(a.Prefixes, func(a, b neighbor.Prefix) int {
		if order := a.Network.Addr().Compare(b.Network.Addr()); order != 0 {
			return order
		}
		return a.Network.Bits() - b.Network.Bits()
	})
	for i, l := range a.Links {
		if !l.Peer.Valid() || l.Peer == a.Origin || l.Cost == 0 || !l.Link.Valid() {
			return Advertisement{}, fmt.Errorf("invalid adjacency %s → %s", a.Origin, l.Peer)
		}
		if i > 0 && a.Links[i-1].Peer == l.Peer && a.Links[i-1].Link == l.Link {
			return Advertisement{}, fmt.Errorf("repeated adjacency %s → %s", a.Origin, l.Peer)
		}
	}
	for i, p := range a.Prefixes {
		if err := p.Validate(); err != nil {
			return Advertisement{}, err
		}
		if i > 0 && a.Prefixes[i-1].Network == p.Network {
			return Advertisement{}, fmt.Errorf("%s repeats prefix %s", a.Origin, p.Network)
		}
	}
	// Empty arrays and null both express an empty part of a full advertisement.
	if len(a.Links) == 0 {
		a.Links = nil
	}
	if len(a.Prefixes) == 0 {
		a.Prefixes = nil
	}
	return a, nil
}

func clone(a Advertisement) Advertisement {
	a.Links = slices.Clone(a.Links)
	a.Prefixes = slices.Clone(a.Prefixes)
	return a
}

func fingerprint(value any) string {
	body, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("canonical model contains nonserializable value: %v", err))
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

type Watermark struct {
	Origin  neighbor.RouterID `json:"origin"`
	Version Version           `json:"version"`
	Digest  string            `json:"digest"`
	Live    bool              `json:"live"`
}

type slot struct {
	ad       Advertisement
	digest   string
	observed time.Time
	age      time.Duration
	live     bool
}

func (s slot) deadline() time.Time {
	return s.observed.Add(time.Duration(s.ad.ValidForMS)*time.Millisecond - s.age)
}

func (s slot) envelope(now time.Time) (Envelope, bool) {
	if (!s.live && !s.ad.Withdraw) || !s.deadline().After(now) {
		return Envelope{}, false
	}
	age := s.age + max(0, now.Sub(s.observed))
	return Envelope{Advertisement: clone(s.ad), AgeMS: age.Milliseconds()}, true
}
