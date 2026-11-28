package fib

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
	"routequill/spf"
)

func add(t testing.TB, d *lsdb.Database, id neighbor.RouterID, seq uint64, prefixes []neighbor.Prefix, links ...lsdb.Adjacency) {
	t.Helper()
	r, err := d.ApplyOrigin(lsdb.Envelope{Advertisement: lsdb.Advertisement{Origin: id,
		Version: lsdb.Version{Incarnation: 1, Sequence: seq}, ValidForMS: 5000, Links: links, Prefixes: prefixes}}, time.Unix(15, 0))
	if err != nil || r.Disposition != lsdb.Accepted {
		t.Fatalf("ingress: %+v %v", r, err)
	}
}

func planned(t testing.TB, s *Store, d *lsdb.Database) *Plan {
	t.Helper()
	g := d.Snapshot()
	p, err := spf.Calculate(g, s.router)
	if err != nil {
		t.Fatal(err)
	}
	r, err := route.Select(g, p)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := s.BuildPlan(r, g)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func f(dst string) Flow {
	return Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: netip.MustParseAddr(dst),
		SourcePort: 1000, DestPort: 2000, Protocol: 17}
}

func TestLongestMatchV1AndCommitBoundary(t *testing.T) {
	dir := t.TempDir()
	stopBefore, stopAfter := false, false
	s, _, err := Open(dir, "A", Hooks{
		BeforePublish: func(r Receipt) error {
			if stopBefore {
				return errors.New("stop before replacement")
			}
			return nil
		},
		AfterPublish: func(r Receipt) error {
			if stopAfter {
				return errors.New("confirmation interrupted")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	less := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.0.0/16")}
	more := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/24")}
	ip6 := neighbor.Prefix{Network: netip.MustParsePrefix("2001:db8:5::/64")}
	d := lsdb.New()
	add(t, d, "A", 1, []neighbor.Prefix{less}, lsdb.Adjacency{Peer: "B", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{more, ip6}, lsdb.Adjacency{Peer: "A", Cost: 2})
	old, err := s.Commit(planned(t, s, d))
	if err != nil || old.Generation != 1 {
		t.Fatalf("first %+v %v", old, err)
	}
	view := s.Snapshot()
	testLookup(t, view, "::ffff:198.51.100.7", "198.51.100.0/24", "B")
	testLookup(t, view, "2001:db8:5::9", "2001:db8:5::/64", "B")
	add(t, d, "B", 2, []neighbor.Prefix{ip6}, lsdb.Adjacency{Peer: "A", Cost: 2})
	p := planned(t, s, d)
	stopBefore = true
	if _, err := s.Commit(p); err == nil {
		t.Fatal("short staged commit succeeded")
	}
	reopened, rec, err := Open(dir, "A", Hooks{})
	if err != nil || rec.Digest != old.Digest {
		t.Fatalf("old image not restored: %+v %v", rec, err)
	}
	testLookup(t, reopened.Snapshot(), "198.51.100.7", "198.51.100.0/24", "B")
	stopAfter, stopBefore = true, false
	now, err := s.Commit(p)
	if err != nil || now.Warning == "" || now.Removed != 1 {
		t.Fatalf("new %+v %v", now, err)
	}
	testLookup(t, s.Snapshot(), "198.51.100.7", "198.51.0.0/16", "")
	testLookup(t, view, "198.51.100.7", "198.51.100.0/24", "B")
	if _, err := s.Commit(p); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("stale plan: %v", err)
	}
	after, rec, err := Open(dir, "A", Hooks{})
	if err != nil || rec.Digest != now.Digest {
		t.Fatalf("new image not recovered: %+v %v", rec, err)
	}
	diff, err := Compare(reopened.Snapshot(), after.Snapshot(), 1)
	if err != nil || diff.SameForwarding || diff.Summary.Removed != 1 || len(diff.Changes) != 1 {
		t.Fatalf("comparison: %+v %v", diff, err)
	}
	if info, err := os.Stat(filepath.Join(dir, ImageName)); err != nil || info.Size() == 0 {
		t.Fatal("v1 FIB was not written")
	}
}

func testLookup(t *testing.T, s *Snapshot, address, prefix string, hop neighbor.RouterID) {
	t.Helper()
	got, err := s.Lookup(f(address))
	if err != nil || !got.Found || got.Prefix.String() != prefix || got.NextHop != hop {
		t.Fatalf("%s lookup = %+v %v", address, got, err)
	}
	// For this fixture the independent oracle scans original v1 prefixes.
	best := -1
	for _, row := range s.Image().Routes {
		addr := netip.MustParseAddr(address).Unmap()
		if row.Prefix.Contains(addr) && row.Prefix.Bits() > best {
			best = row.Prefix.Bits()
		}
	}
	if got.Prefix.Bits() != best {
		t.Fatal("indexed lookup differs from slow mask scan")
	}
}

func BenchmarkMaskedLookup(b *testing.B) {
	const size = 100000
	routes := make([]neighbor.Prefix, 0, size+1)
	routes = append(routes, neighbor.Prefix{Network: netip.MustParsePrefix("2001:db8::/32")})
	for i := range size {
		p := netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
		routes = append(routes, neighbor.Prefix{Network: p})
	}
	d := lsdb.New()
	add(b, d, "A", 1, routes)
	s, _, err := Open("", "A", Hooks{})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := s.Commit(planned(b, s, d)); err != nil {
		b.Fatal(err)
	}
	flows := []Flow{f("10.0.5.8"), f("2001:db8::10"), f("2001:db9::1"), f("192.0.2.2")}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for row := range 256 {
			d, err := s.Lookup(flows[row%len(flows)])
			if err != nil || d.Found != (row%len(flows) < 2) {
				b.Fatalf("masked lookup failed: %+v %v", d, err)
			}
		}
	}
	b.ReportMetric(256, "lookups/op")
}

func TestParallelDecisionCarriesLinkIdentity(t *testing.T) {
	d := lsdb.New()
	less := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.0.0/16")}
	add(t, d, "A", 1, nil,
		lsdb.Adjacency{Peer: "B", Link: "l1", Cost: 2},
		lsdb.Adjacency{Peer: "B", Link: "l2", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{less},
		lsdb.Adjacency{Peer: "A", Link: "l1", Cost: 2},
		lsdb.Adjacency{Peer: "A", Link: "l2", Cost: 2})
	s, _, err := Open("", "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(planned(t, s, d)); err != nil {
		t.Fatal(err)
	}
	img := s.Snapshot().Image()
	row, ok := s.Snapshot().Exact(less.Network)
	if !ok || len(row.NextLinks) != 2 {
		t.Fatalf("route %+v", row)
	}
	_ = img
	// Every eligible flow must select a hop and a matching, non-empty link.
	seen := map[neighbor.LinkID]bool{}
	for port := 1000; port < 1100; port++ {
		got, err := s.Lookup(Flow{Source: netip.MustParseAddr("192.0.2.1"),
			Destination: netip.MustParseAddr("198.51.1.1"), SourcePort: uint16(port), DestPort: 2000, Protocol: 17})
		if err != nil || got.NextHop != "B" || got.NextLink == "" {
			t.Fatalf("lookup %d: %+v %v", port, got, err)
		}
		seen[got.NextLink] = true
	}
	if !seen["l1"] || !seen["l2"] {
		t.Fatalf("flow hash never exercised all links: %+v", seen)
	}
	// A decision image round-trips with aligned vectors intact.
	var buf bytes.Buffer
	json.NewEncoder(&buf).Encode(img)
	reloaded, err := Restore(&buf)
	if err != nil {
		t.Fatal(err)
	}
	row2, _ := reloaded.Exact(less.Network)
	if !slices.Equal(row.NextLinks, row2.NextLinks) || !slices.Equal(row.NextHops, row2.NextHops) {
		t.Fatalf("round trip lost link identity: %+v vs %+v", row, row2)
	}
}
