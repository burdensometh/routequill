package fib

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net/netip"
	"slices"

	"routequill/neighbor"
)

const (
	HashV1 = 1
	// HashV2 selects the low-migration HRW (rendezvous) ordering for a prefix.
	HashV2 = 2
)

type Flow struct {
	Source      netip.Addr `json:"source"`
	Destination netip.Addr `json:"destination"`
	SourcePort  uint16     `json:"source_port"`
	DestPort    uint16     `json:"destination_port"`
	Protocol    uint8      `json:"protocol"`
}

func (f Flow) Normalize() (Flow, error) {
	if !f.Source.IsValid() || !f.Destination.IsValid() || f.Source.Zone() != "" ||
		f.Destination.Zone() != "" || f.Protocol == 0 {
		return Flow{}, fmt.Errorf("flow requires source and destination addresses and a protocol number")
	}
	f.Source = f.Source.Unmap()
	f.Destination = f.Destination.Unmap()
	return f, nil
}

// flowKey is the canonical byte encoding of a normalized flow. The address
// family tag keeps IPv4 and IPv6 inputs apart even when their bytes coincide.
func flowKey(f Flow) []byte {
	buf := make([]byte, 0, 39)
	for _, a := range []netip.Addr{f.Source, f.Destination} {
		if a.Is4() {
			v := a.As4()
			buf = append(buf, 4)
			buf = append(buf, v[:]...)
		} else {
			v := a.As16()
			buf = append(buf, 6)
			buf = append(buf, v[:]...)
		}
	}
	buf = binary.BigEndian.AppendUint16(buf, f.SourcePort)
	buf = binary.BigEndian.AppendUint16(buf, f.DestPort)
	buf = append(buf, f.Protocol)
	return buf
}

func flowGroup(f Flow, n int) int {
	hash := sha256.Sum256(flowKey(f))
	return int(binary.BigEndian.Uint64(hash[:8]) % uint64(n))
}

// hopWeight scores one candidate first hop for a flow. Every (flow, hop) pair
// is hashed independently, so adding or removing a hop never changes the
// relative ordering of the surviving hops — the low-migration property.
func hopWeight(key []byte, hop neighbor.RouterID) [32]byte {
	buf := make([]byte, 0, len(key)+len(hop))
	buf = append(buf, key...)
	buf = append(buf, hop...)
	return sha256.Sum256(buf)
}

// rendezvousHop implements HRW selection over the already deterministically
// ordered ECMP vector. Ties on identical 32-byte weights are resolved by hop
// ID, keeping the choice stable across processes and restarts.
func rendezvousHop(f Flow, hops []neighbor.RouterID) neighbor.RouterID {
	key := flowKey(f)
	winner := hops[0]
	winWeight := hopWeight(key, winner)
	for _, hop := range hops[1:] {
		weight := hopWeight(key, hop)
		if slices.Compare(weight[:], winWeight[:]) > 0 ||
			(weight == winWeight && hop > winner) {
			winner = hop
			winWeight = weight
		}
	}
	return winner
}

func SelectedHop(f Flow, hops []neighbor.RouterID) (neighbor.RouterID, error) {
	return selectHop(f, hops, HashV1)
}

// SelectedHopV2 applies the low-migration v2 choice to an ECMP vector.
func SelectedHopV2(f Flow, hops []neighbor.RouterID) (neighbor.RouterID, error) {
	return selectHop(f, hops, HashV2)
}

func selectHop(f Flow, hops []neighbor.RouterID, version int) (neighbor.RouterID, error) {
	f, err := f.Normalize()
	if err != nil {
		return "", err
	}
	if len(hops) == 0 {
		return "", fmt.Errorf("empty next-hop vector")
	}
	if version == HashV2 {
		return rendezvousHop(f, hops), nil
	}
	return hops[flowGroup(f, len(hops))], nil
}
