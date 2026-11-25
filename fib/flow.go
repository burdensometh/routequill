package fib

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net/netip"

	"routequill/neighbor"
)

const HashV1 = 1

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

func flowGroup(f Flow, n int) int {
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
	hash := sha256.Sum256(buf)
	return int(binary.BigEndian.Uint64(hash[:8]) % uint64(n))
}

func SelectedHop(f Flow, hops []neighbor.RouterID) (neighbor.RouterID, error) {
	f, err := f.Normalize()
	if err != nil {
		return "", err
	}
	if len(hops) == 0 {
		return "", fmt.Errorf("empty next-hop vector")
	}
	return hops[flowGroup(f, len(hops))], nil
}
