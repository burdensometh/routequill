package fib

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

func cand(pfx string, local bool, metric uint64, origins string, hops ...string) route.Candidate {
	c := route.Candidate{Prefix: netip.MustParsePrefix(pfx), Local: local, Metric: metric}
	for _, o := range origins {
		c.Origins = append(c.Origins, neighbor.RouterID(o))
	}
	for _, h := range hops {
		c.NextHops = append(c.NextHops, neighbor.RouterID(h))
	}
	return c
}

func prefixes(routes []route.Candidate) []string {
	var out []string
	for _, c := range routes {
		out = append(out, c.Prefix.String())
	}
	return out
}

func expectSummarize(t *testing.T, in []route.Candidate, want []route.Candidate, wantGroups []Group) {
	t.Helper()
	before := slices.Clone(in)
	got, groups := Summarize(in)
	if !slices.EqualFunc(got, want, route.Equal) {
		t.Fatalf("routes = %v, want %v", prefixes(got), prefixes(want))
	}
	if !slices.EqualFunc(groups, wantGroups, func(a, b Group) bool {
		return a.Summary == b.Summary && slices.Equal(a.Covered, b.Covered)
	}) {
		t.Fatalf("groups = %+v, want %+v", groups, wantGroups)
	}
	if !slices.EqualFunc(in, before, route.Equal) {
		t.Fatal("summarize mutated its input")
	}
	if !slices.IsSortedFunc(got, func(a, b route.Candidate) int { return route.ComparePrefix(a.Prefix, b.Prefix) }) {
		t.Fatal("summarized routes are not canonical")
	}
}

func TestSummarizeMergeGate(t *testing.T) {
	low := "198.51.100.0/25"
	high := "198.51.100.128/25"
	whole := "198.51.100.0/24"
	pair := []string{low, high}
	group := Group{Summary: netip.MustParsePrefix(whole),
		Covered: []netip.Prefix{netip.MustParsePrefix(low), netip.MustParsePrefix(high)}}

	t.Run("identical delivery merges", func(t *testing.T) {
		expectSummarize(t,
			[]route.Candidate{cand(low, false, 4, "D", "B"), cand(high, false, 4, "D", "B")},
			[]route.Candidate{cand(whole, false, 4, "D", "B")},
			[]Group{group})
	})
	t.Run("ordered first hops must match", func(t *testing.T) {
		in := []route.Candidate{cand(low, false, 4, "D", "B", "C"), cand(high, false, 4, "D", "C", "B")}
		expectSummarize(t, in, in, nil)
	})
	t.Run("different hops stay separate", func(t *testing.T) {
		in := []route.Candidate{cand(low, false, 4, "D", "B"), cand(high, false, 4, "E", "C")}
		expectSummarize(t, in, in, nil)
	})
	t.Run("delivery action must match", func(t *testing.T) {
		in := []route.Candidate{cand(low, true, 0, "A"), cand(high, false, 4, "D", "B")}
		expectSummarize(t, in, in, nil)
	})
	t.Run("one child cannot cover the parent", func(t *testing.T) {
		in := []route.Candidate{cand(low, false, 4, "D", "B")}
		expectSummarize(t, in, in, nil)
	})
	t.Run("nested prefixes are not siblings", func(t *testing.T) {
		in := []route.Candidate{cand(low, false, 4, "D", "B"), cand("198.51.100.0/26", false, 4, "D", "B")}
		expectSummarize(t, in, in, nil)
	})
	t.Run("metric and origin may differ", func(t *testing.T) {
		expectSummarize(t,
			[]route.Candidate{cand(low, false, 5, "D", "B"), cand(high, false, 7, "E", "B")},
			[]route.Candidate{cand(whole, false, 5, "DE", "B")},
			[]Group{group})
	})
	t.Run("local halves merge locally", func(t *testing.T) {
		expectSummarize(t,
			[]route.Candidate{cand(low, true, 0, "A"), cand(high, true, 2, "A")},
			[]route.Candidate{cand(whole, true, 0, "A")},
			[]Group{group})
	})
	t.Run("parent route is shadowed by covering children", func(t *testing.T) {
		expectSummarize(t,
			[]route.Candidate{
				cand(whole, false, 1, "X", "X"),
				cand(low, false, 4, "D", "Y"),
				cand(high, false, 4, "D", "Y"),
			},
			[]route.Candidate{cand(whole, false, 4, "D", "Y")},
			[]Group{group})
	})
	t.Run("matching summaries merge upward", func(t *testing.T) {
		other := []string{"198.51.101.0/25", "198.51.101.128/25"}
		in := []route.Candidate{
			cand(pair[0], false, 4, "D", "B"), cand(pair[1], false, 4, "D", "B"),
			cand(other[0], false, 4, "D", "B"), cand(other[1], false, 4, "D", "B"),
		}
		expectSummarize(t,
			in,
			[]route.Candidate{cand("198.51.100.0/23", false, 4, "D", "B")},
			[]Group{{Summary: netip.MustParsePrefix("198.51.100.0/23"),
				Covered: []netip.Prefix{netip.MustParsePrefix(pair[0]), netip.MustParsePrefix(pair[1]),
					netip.MustParsePrefix(other[0]), netip.MustParsePrefix(other[1])}}})
	})
	t.Run("unmatched sibling summaries stop", func(t *testing.T) {
		in := []route.Candidate{
			cand(pair[0], false, 4, "D", "B"), cand(pair[1], false, 4, "D", "B"),
			cand("198.51.101.0/25", false, 4, "D", "C"), cand("198.51.101.128/25", false, 4, "D", "C"),
		}
		expectSummarize(t,
			in,
			[]route.Candidate{
				cand("198.51.100.0/24", false, 4, "D", "B"),
				cand("198.51.101.0/24", false, 4, "D", "C"),
			},
			[]Group{
				group,
				{Summary: netip.MustParsePrefix("198.51.101.0/24"),
					Covered: []netip.Prefix{netip.MustParsePrefix("198.51.101.0/25"), netip.MustParsePrefix("198.51.101.128/25")}},
			})
	})
	t.Run("ipv6 siblings merge", func(t *testing.T) {
		expectSummarize(t,
			[]route.Candidate{
				cand("2001:db8:5::/65", false, 4, "D", "B"),
				cand("2001:db8:5:0:8000::/65", false, 4, "D", "B"),
			},
			[]route.Candidate{cand("2001:db8:5::/64", false, 4, "D", "B")},
			[]Group{{Summary: netip.MustParsePrefix("2001:db8:5::/64"),
				Covered: []netip.Prefix{netip.MustParsePrefix("2001:db8:5::/65"), netip.MustParsePrefix("2001:db8:5:0:8000::/65")}}})
	})
	t.Run("unrelated routes are kept", func(t *testing.T) {
		in := []route.Candidate{
			cand(low, false, 4, "D", "B"), cand(high, false, 4, "D", "B"),
			cand("203.0.113.0/24", false, 9, "E", "C"),
		}
		expectSummarize(t, in,
			[]route.Candidate{cand(whole, false, 4, "D", "B"), cand("203.0.113.0/24", false, 9, "E", "C")},
			[]Group{group})
	})
}

func equivalenceFixture(t *testing.T) (*Store, *Store) {
	t.Helper()
	plain, _, err := Open("", "A", Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	condensed, _, err := Open("", "A", Hooks{}, true)
	if err != nil {
		t.Fatal(err)
	}
	own := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/24")}
	inside := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/26")}
	low := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/25")}
	high := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.128/25")}
	d := lsdb.New()
	add(t, d, "A", 1, nil, lsdb.Adjacency{Peer: "B", Cost: 2}, lsdb.Adjacency{Peer: "C", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{own, inside}, lsdb.Adjacency{Peer: "A", Cost: 2})
	add(t, d, "C", 1, nil, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, d, "D", 1, []neighbor.Prefix{low, high}, lsdb.Adjacency{Peer: "C", Cost: 2})
	if _, err := plain.Commit(planned(t, plain, d)); err != nil {
		t.Fatal(err)
	}
	if _, err := condensed.Commit(planned(t, condensed, d)); err != nil {
		t.Fatal(err)
	}
	return plain, condensed
}

func TestSummarizedInstallMatchesOriginalLongestMatch(t *testing.T) {
	plain, condensed := equivalenceFixture(t)
	image := condensed.Snapshot().Image()
	if len(image.Routes) != 2 || len(image.Groups) != 1 {
		t.Fatalf("summarized image: %d routes %d groups", len(image.Routes), len(image.Groups))
	}
	summary, ok := condensed.Snapshot().Exact(netip.MustParsePrefix("198.51.100.0/24"))
	if !ok || summary.Local || !slices.Equal(summary.NextHops, []neighbor.RouterID{"C"}) {
		t.Fatalf("summary must carry the covering children's delivery: %+v", summary)
	}
	covered := image.Groups[0].Covered
	if image.Groups[0].Summary.String() != "198.51.100.0/24" || len(covered) != 2 ||
		covered[0].String() != "198.51.100.0/25" || covered[1].String() != "198.51.100.128/25" {
		t.Fatalf("group does not list the original prefixes: %+v", image.Groups[0])
	}
	// Every flow in and around the space must select the same delivery
	// as longest match against the original routes.
	for _, address := range []string{
		"198.51.100.7", "198.51.100.63", "198.51.100.100", "198.51.100.127",
		"198.51.100.129", "198.51.100.200", "198.51.100.255",
		"198.51.101.9", "192.0.2.9",
	} {
		for port := 1000; port < 1004; port++ {
			flow := Flow{Source: netip.MustParseAddr("192.0.2.1"), Destination: netip.MustParseAddr(address),
				SourcePort: uint16(port), DestPort: 2000, Protocol: 17}
			want, err := plain.Snapshot().Lookup(flow)
			if err != nil {
				t.Fatal(err)
			}
			got, err := condensed.Snapshot().Lookup(flow)
			if err != nil {
				t.Fatal(err)
			}
			if got.Found != want.Found || got.Local != want.Local || got.NextHop != want.NextHop {
				t.Fatalf("%s port %d: summarized %+v, original %+v", address, port, got, want)
			}
		}
	}
	got, err := condensed.Snapshot().Lookup(f("198.51.100.100"))
	if err != nil || got.Prefix.String() != "198.51.100.0/24" || got.NextHop != "C" {
		t.Fatalf("summarized lookup: %+v %v", got, err)
	}
}

func TestSummarizedWithdrawalCannotMatchWithdrawnSpace(t *testing.T) {
	s, _, err := Open("", "A", Hooks{}, true)
	if err != nil {
		t.Fatal(err)
	}
	less := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.0.0/16")}
	low := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/25")}
	high := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.128/25")}
	d := lsdb.New()
	add(t, d, "A", 1, nil, lsdb.Adjacency{Peer: "B", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{less}, lsdb.Adjacency{Peer: "A", Cost: 2}, lsdb.Adjacency{Peer: "D", Cost: 2})
	add(t, d, "D", 1, []neighbor.Prefix{low, high}, lsdb.Adjacency{Peer: "B", Cost: 2})
	if _, err := s.Commit(planned(t, s, d)); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Snapshot().Lookup(f("198.51.100.200")); got.Prefix.String() != "198.51.100.0/24" {
		t.Fatalf("expected the installed summary to match: %+v", got)
	}
	add(t, d, "D", 2, []neighbor.Prefix{low}, lsdb.Adjacency{Peer: "B", Cost: 2})
	if _, err := s.Commit(planned(t, s, d)); err != nil {
		t.Fatal(err)
	}
	image := s.Snapshot().Image()
	if len(image.Groups) != 0 || len(image.Routes) != 2 {
		t.Fatalf("summary survived a withdrawn half: %d routes %+v", len(image.Routes), image.Groups)
	}
	if _, ok := s.Snapshot().Exact(netip.MustParsePrefix("198.51.100.0/24")); ok {
		t.Fatal("withdrawn half still summarized")
	}
	// The withdrawn half must fall through to the less specific original
	// route; the summary must never answer for it.
	got, err := s.Snapshot().Lookup(f("198.51.100.200"))
	if err != nil || got.Prefix.String() != "198.51.0.0/16" || got.NextHop != "B" {
		t.Fatalf("withdrawn space matched %+v %v", got, err)
	}
	got, err = s.Snapshot().Lookup(f("198.51.100.7"))
	if err != nil || got.Prefix.String() != "198.51.100.0/25" || got.NextHop != "B" {
		t.Fatalf("remaining half: %+v %v", got, err)
	}
}

func TestSummarizedImageSurvivesRestore(t *testing.T) {
	dir := t.TempDir()
	s, _, err := Open(dir, "A", Hooks{}, true)
	if err != nil {
		t.Fatal(err)
	}
	low := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.0/25")}
	high := neighbor.Prefix{Network: netip.MustParsePrefix("198.51.100.128/25")}
	d := lsdb.New()
	add(t, d, "A", 1, nil, lsdb.Adjacency{Peer: "B", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{low, high}, lsdb.Adjacency{Peer: "A", Cost: 2})
	committed, err := s.Commit(planned(t, s, d))
	if err != nil {
		t.Fatal(err)
	}
	reopened, rec, err := Open(dir, "A", Hooks{}, true)
	if err != nil || !rec.Recovered || rec.Digest != committed.Digest {
		t.Fatalf("reopen: %+v %v", rec, err)
	}
	image := reopened.Snapshot().Image()
	if len(image.Groups) != 1 || image.Groups[0].Summary.String() != "198.51.100.0/24" ||
		len(image.Groups[0].Covered) != 2 {
		t.Fatalf("groups did not persist: %+v", image.Groups)
	}
	got, err := reopened.Snapshot().Lookup(f("198.51.100.200"))
	if err != nil || got.Prefix.String() != "198.51.100.0/24" || got.NextHop != "B" {
		t.Fatalf("restored lookup: %+v %v", got, err)
	}
	file, err := os.Open(filepath.Join(dir, ImageName))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	standalone, err := Restore(file)
	if err != nil || len(standalone.Image().Groups) != 1 {
		t.Fatalf("standalone restore: %+v %v", standalone, err)
	}
}

func TestCapturedImageWithoutGroupsStillRestores(t *testing.T) {
	file, err := os.Open(filepath.Join("..", "examples", "state-v1", "fib-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	img, err := Restore(file)
	if err != nil {
		t.Fatal(err)
	}
	if img.Image().Groups != nil || img.Count() != 3 {
		t.Fatalf("captured v1 image: %+v", img.Image())
	}
}

func TestSummarizedImageGroupsAreValidated(t *testing.T) {
	_, condensed := equivalenceFixture(t)
	base := condensed.Snapshot().Image()
	roundTrip := func(mutate func(*ImageV1)) error {
		img := base
		img.Groups = slices.Clone(base.Groups)
		mutate(&img)
		img.Digest = ""
		digest, err := checkDigest(img)
		if err != nil {
			t.Fatal(err)
		}
		img.Digest = digest
		raw, err := json.Marshal(img)
		if err != nil {
			t.Fatal(err)
		}
		_, err = Restore(bytes.NewReader(raw))
		return err
	}
	if err := roundTrip(func(*ImageV1) {}); err != nil {
		t.Fatalf("valid re-signed image rejected: %v", err)
	}
	cases := map[string]func(*ImageV1){
		"coverage outside summary": func(img *ImageV1) {
			img.Groups[0].Covered = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}
		},
		"summary not installed": func(img *ImageV1) {
			img.Groups[0].Summary = netip.MustParsePrefix("198.51.104.0/24")
		},
		"coverage is an installed route": func(img *ImageV1) {
			img.Groups[0].Covered = []netip.Prefix{netip.MustParsePrefix("198.51.100.0/26")}
		},
		"repeated coverage": func(img *ImageV1) {
			img.Groups[0].Covered = []netip.Prefix{netip.MustParsePrefix("198.51.100.0/25"), netip.MustParsePrefix("198.51.100.0/25")}
		},
		"repeated group": func(img *ImageV1) {
			img.Groups = append(img.Groups, img.Groups[0])
		},
	}
	for name, mutate := range cases {
		if err := roundTrip(mutate); err == nil {
			t.Fatalf("%s: tampered groups accepted", name)
		}
	}
}

func TestSummarizeWithoutPairsKeepsImageIdentical(t *testing.T) {
	plain, condensed := func() (*Store, *Store) {
		one, _, err := Open("", "A", Hooks{})
		if err != nil {
			t.Fatal(err)
		}
		two, _, err := Open("", "A", Hooks{}, true)
		if err != nil {
			t.Fatal(err)
		}
		return one, two
	}()
	d := lsdb.New()
	add(t, d, "A", 1, nil, lsdb.Adjacency{Peer: "B", Cost: 2})
	add(t, d, "B", 1, []neighbor.Prefix{
		{Network: netip.MustParsePrefix("198.51.100.0/24")},
		{Network: netip.MustParsePrefix("203.0.113.0/24")},
	}, lsdb.Adjacency{Peer: "A", Cost: 2})
	before, err := plain.Commit(planned(t, plain, d))
	if err != nil {
		t.Fatal(err)
	}
	after, err := condensed.Commit(planned(t, condensed, d))
	if err != nil {
		t.Fatal(err)
	}
	if before.Digest != after.Digest || len(condensed.Snapshot().Image().Groups) != 0 {
		t.Fatalf("summarization without eligible pairs changed the image: %s != %s", before.Digest, after.Digest)
	}
}

func BenchmarkSummarize(b *testing.B) {
	routes := make([]route.Candidate, 0, 100000)
	for i := range 100000 {
		p := netip.PrefixFrom(netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), 32)
		routes = append(routes, route.Candidate{Prefix: p, Metric: 11,
			Origins: []neighbor.RouterID{"D"}, NextHops: []neighbor.RouterID{"B"}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, groups := Summarize(routes)
		if len(out) == 0 || len(groups) == 0 {
			b.Fatal("expected the sequential space to summarize")
		}
	}
}
