package probe

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"

	"routequill/fib"
	"routequill/neighbor"
)

type Outcome string

const (
	Delivered    Outcome = "delivered"
	NoRoute      Outcome = "no-route"
	LinkDown     Outcome = "link-down"
	HopsExceeded Outcome = "hop-limit"
	NoEndpoint   Outcome = "no-endpoint"
	Terminated   Outcome = "terminated"
)

const MaxHops = 32
const MaxPayload = 512
const MaxPending = 128

type Hop struct {
	Router   neighbor.RouterID `json:"router"`
	Previous neighbor.RouterID `json:"previous,omitempty"`
	Decision fib.Decision      `json:"decision"`
	Session  uint64            `json:"session,omitempty"`
}

type Request struct {
	Version int               `json:"version"`
	ID      string            `json:"id"`
	Origin  neighbor.RouterID `json:"origin"`
	Flow    fib.Flow          `json:"flow"`
	Limit   int               `json:"limit"`
	Payload []byte            `json:"payload"`
	Hops    []Hop             `json:"hops"`
}

type Trace struct {
	Version int               `json:"version"`
	ID      string            `json:"id"`
	Origin  neighbor.RouterID `json:"origin"`
	At      neighbor.RouterID `json:"terminal"`
	Result  Outcome           `json:"result"`
	Flow    fib.Flow          `json:"flow"`
	Digest  string            `json:"payload_sha256"`
	Hops    []Hop             `json:"hops"`
	Detail  string            `json:"detail,omitempty"`
}

func checkRequest(p Request) error {
	if p.Version != 1 || !validToken(p.ID, 16) || !p.Origin.Valid() || p.Limit < 1 || p.Limit > MaxHops ||
		len(p.Payload) > MaxPayload || len(p.Hops) > p.Limit {
		return fmt.Errorf("invalid probe request")
	}
	canonical, err := p.Flow.Normalize()
	if err != nil || canonical != p.Flow {
		return fmt.Errorf("noncanonical probe flow")
	}
	return checkHops(p.Origin, p.Hops)
}

func checkHops(origin neighbor.RouterID, hops []Hop) error {
	var previous neighbor.RouterID
	for i, h := range hops {
		if !h.Router.Valid() || h.Decision.Router != h.Router || h.Previous != previous ||
			(i == 0 && h.Router != origin) ||
			(i > 0 && hops[i-1].Decision.NextHop != h.Router) {
			return fmt.Errorf("inconsistent probe hop %d", i+1)
		}
		previous = h.Router
	}
	return nil
}

func checkTrace(t Trace, from neighbor.RouterID) error {
	if t.Version != 1 || t.At != from || !validToken(t.ID, 16) || !validToken(t.Digest, 32) ||
		!t.Origin.Valid() || len(t.Hops) == 0 || len(t.Hops) > MaxHops ||
		t.Hops[len(t.Hops)-1].Router != t.At {
		return fmt.Errorf("invalid probe trace")
	}
	switch t.Result {
	case Delivered, NoRoute, LinkDown, HopsExceeded, NoEndpoint, Terminated:
	default:
		return fmt.Errorf("unknown probe outcome")
	}
	if err := checkHops(t.Origin, t.Hops); err != nil {
		return err
	}
	if t.Result == Delivered && !t.Hops[len(t.Hops)-1].Decision.Local {
		return fmt.Errorf("delivery requires a local destination")
	}
	if t.Result == Terminated && !t.Hops[len(t.Hops)-1].Decision.Terminate {
		return fmt.Errorf("termination requires an explicit terminate decision")
	}
	return nil
}

func validToken(s string, size int) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == size && hex.EncodeToString(b) == s
}

func decode[T any](body []byte) (T, error) {
	var value T
	err := neighbor.DecodeJSON(bytes.NewReader(body), 1<<20, &value)
	return value, err
}

func encode(v any) ([]byte, error) { return json.Marshal(v) }

func digest(payload []byte) string {
	h := sha256.Sum256(payload)
	return hex.EncodeToString(h[:])
}

type NetworkMatch func(netip.Addr) bool
