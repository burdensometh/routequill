package fib

import (
	"net/netip"
	"testing"

	"routequill/neighbor"
)

func sampleFlow(port uint16) Flow {
	return Flow{Source: netip.MustParseAddr("192.0.2.10"), Destination: netip.MustParseAddr("198.51.100.7"),
		SourcePort: port, DestPort: 33434, Protocol: 17}
}

func v2Hop(t *testing.T, f Flow, hops []neighbor.RouterID) neighbor.RouterID {
	t.Helper()
	got, err := SelectedHopV2(f, hops)
	if err != nil {
		t.Fatalf("v2 selection: %v", err)
	}
	return got
}

// v2Choice mirrors Snapshot.Lookup's per-route dispatch so the tests exercise
// the exact selection path used by an installed table.
func v2Choice(t *testing.T, f Flow, hops []neighbor.RouterID) neighbor.RouterID {
	t.Helper()
	return v2Hop(t, f, hops)
}

func TestV2IsDeterministicAndIndependentOfHopOrder(t *testing.T) {
	hops := []neighbor.RouterID{"B", "C", "D", "E"}
	for port := uint16(12000); port < 12032; port++ {
		f := sampleFlow(port)
		first := v2Choice(t, f, hops)
		for attempt := 0; attempt < 8; attempt++ {
			shuffled := []neighbor.RouterID{hops[attempt%4], hops[(attempt+1)%4], hops[(attempt+2)%4], hops[(attempt+3)%4]}
			if got := v2Choice(t, f, shuffled); got != first {
				t.Fatalf("flow %d: choice %s depends on vector order %v", port, got, shuffled)
			}
		}
	}
}

func TestV2RemovalKeepsFlowsOnSurvivingHops(t *testing.T) {
	original := []neighbor.RouterID{"B", "C", "D"}
	assignments := make(map[uint16]neighbor.RouterID, 64)
	for port := uint16(12000); port < 12064; port++ {
		assignments[port] = v2Choice(t, sampleFlow(port), original)
	}
	// Remove one equal-cost first hop at a time; flows bound to a surviving
	// member must keep that exact next hop.
	for _, removed := range original {
		survivors := make([]neighbor.RouterID, 0, len(original)-1)
		for _, h := range original {
			if h != removed {
				survivors = append(survivors, h)
			}
		}
		for port, before := range assignments {
			after := v2Choice(t, sampleFlow(port), survivors)
			if before != removed && after != before {
				t.Fatalf("removing %s moved flow %d from healthy hop %s to %s", removed, port, before, after)
			}
			if before == removed && after == removed {
				t.Fatalf("flow %d still resolves to removed hop %s", port, removed)
			}
		}
	}
}

func TestV2AdditionOnlyMovesFlowsWonByNewMember(t *testing.T) {
	before := []neighbor.RouterID{"B", "C"}
	after := []neighbor.RouterID{"B", "C", "D"}
	assignments := make(map[uint16]neighbor.RouterID, 128)
	for port := uint16(12000); port < 12128; port++ {
		assignments[port] = v2Choice(t, sampleFlow(port), before)
	}
	movedToNew := 0
	for port, oldHop := range assignments {
		newHop := v2Choice(t, sampleFlow(port), after)
		switch newHop {
		case oldHop:
			// Staying on the existing member is the low-migration guarantee.
		case "D":
			movedToNew++
		default:
			t.Fatalf("adding D moved flow %d between old members %s -> %s", port, oldHop, newHop)
		}
	}
	if movedToNew == 0 {
		t.Fatal("new member D never received a flow from a uniform flow sample")
	}
	// With a third member, HRW expects roughly one third of flows to move.
	// Require a conservative band so a broken mapping cannot pass by chance.
	ratio := float64(movedToNew) / float64(len(assignments))
	if ratio < 0.15 || ratio > 0.55 {
		t.Fatalf("new member share %.2f is outside the expected ~1/3 band", ratio)
	}
}

func TestV2SpreadsUniformFlowsAcrossEveryMember(t *testing.T) {
	hops := []neighbor.RouterID{"B", "C", "D", "E"}
	const samples = 512
	counts := make(map[neighbor.RouterID]int, len(hops))
	for port := uint16(20000); port < 20000+samples; port++ {
		counts[v2Choice(t, sampleFlow(port), hops)]++
	}
	if len(counts) != len(hops) {
		t.Fatalf("not every member received traffic: %+v", counts)
	}
	expected := samples / len(hops)
	for hop, n := range counts {
		// Allow generous slack for a finite sample while catching skew/bugs.
		if n < expected/2 || n > expected*2 {
			t.Fatalf("member %s got %d of %d flows, expected ~%d", hop, n, samples, expected)
		}
	}
}

func TestV1AndV2CoexistAndDiffer(t *testing.T) {
	hops := []neighbor.RouterID{"B", "C", "D"}
	f := sampleFlow(12000)
	v1, err := SelectedHop(f, hops)
	if err != nil {
		t.Fatal(err)
	}
	v2 := v2Choice(t, f, hops)
	if v1 == "" || v2 == "" {
		t.Fatal("empty selection")
	}
	// Both mappings must be stable across repeated calls within their version.
	if got, _ := SelectedHop(f, hops); got != v1 {
		t.Fatal("v1 mapping is not stable")
	}
	if got := v2Choice(t, f, hops); got != v2 {
		t.Fatal("v2 mapping is not stable")
	}
	// Enumerate a large sample to prove the mappings are genuinely distinct.
	differ := 0
	for port := uint16(12000); port < 12256; port++ {
		flow := sampleFlow(port)
		one, _ := SelectedHop(flow, hops)
		two := v2Choice(t, flow, hops)
		if one != two {
			differ++
		}
	}
	if differ == 0 {
		t.Fatal("v2 selection never differs from the v1 modulo hash")
	}
}
