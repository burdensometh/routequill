package lsdb

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"routequill/neighbor"
)

// bigPrefixEnvelope builds an advertisement whose body is dominated by a large
// prefix set, so the difference between a full and a targeted repair is visible
// in copied wire bytes rather than hidden by envelope overhead.
func bigPrefixEnvelope(t *testing.T, id neighbor.RouterID, seq uint64, prefixes int) Envelope {
	t.Helper()
	ad := Advertisement{
		Origin:     id,
		Version:    Version{Incarnation: 1, Sequence: seq},
		ValidForMS: 60_000,
		Prefixes:   make([]neighbor.Prefix, 0, prefixes),
	}
	for i := range prefixes {
		p, err := netip.ParsePrefix(fmt.Sprintf("198.51.%d.%d/32", i/254, 1+(i%254)))
		if err != nil {
			t.Fatal(err)
		}
		ad.Prefixes = append(ad.Prefixes, neighbor.Prefix{Network: p, Cost: 5})
	}
	return Envelope{Advertisement: ad}
}

func TestRepairSetOnlyMaterializesLaggingOrigins(t *testing.T) {
	now := time.Unix(1_000, 0)
	db := New()
	const origins = 8
	const prefixesPerOrigin = 256
	ids := make([]neighbor.RouterID, 0, origins)
	envelopes := make([]Envelope, 0, origins)
	for i := range origins {
		id := neighbor.RouterID(fmt.Sprintf("r%d", i))
		ids = append(ids, id)
		e := bigPrefixEnvelope(t, id, 1, prefixesPerOrigin)
		if r, err := db.ApplyOrigin(e, now); err != nil || r.Disposition != Accepted {
			t.Fatalf("seed %s: %+v %v", id, r, err)
		}
		envelopes = append(envelopes, e)
	}

	// The peer holds a high watermark for every origin except the last one, so
	// the two databases are nearly synchronized: exactly one origin lags.
	current := db.Snapshot().Watermarks()
	peer := make([]Watermark, 0, len(current)-1)
	for _, w := range current {
		if w.Origin != ids[origins-1] {
			peer = append(peer, w)
		}
	}
	if len(peer) != origins-1 {
		t.Fatalf("peer inventory size = %d, want %d", len(peer), origins-1)
	}

	repairs := db.RepairSet(peer, now)
	if len(repairs) != 1 || repairs[0].Advertisement.Origin != ids[origins-1] {
		t.Fatalf("repairs = %+v, want only the single lagging origin", repairs)
	}

	// Same large-prefix inventory reported two ways: what a full copy of every
	// live origin would cost versus what the targeted repair actually sends.
	full := db.Advertisements(now)
	fullBytes := 0
	for _, e := range full {
		b, err := json.Marshal(Envelope{Advertisement: e.Advertisement})
		if err != nil {
			t.Fatal(err)
		}
		fullBytes += len(b)
	}
	repairBytes := 0
	for _, e := range repairs {
		b, err := json.Marshal(Envelope{Advertisement: e.Advertisement})
		if err != nil {
			t.Fatal(err)
		}
		repairBytes += len(b)
	}
	t.Logf("large-prefix inventory (%d origins, %d prefixes each): full copy %d origins / %d bytes -> repair %d origins / %d bytes",
		len(full), prefixesPerOrigin, len(full), fullBytes, len(repairs), repairBytes)
	if len(repairs) >= len(full) {
		t.Fatalf("repair did not narrow origin count: %d >= %d", len(repairs), len(full))
	}
	if repairBytes >= fullBytes {
		t.Fatalf("repair did not reduce copied bytes: %d >= %d", repairBytes, fullBytes)
	}

	// An origin held at an equal watermark never produces a repair, even when
	// the digest collides or the entry is simply present.
	equal := append([]Watermark(nil), current...)
	if got := db.RepairSet(equal, now); len(got) != 0 {
		t.Fatalf("equal high watermarks produced %d repairs", len(got))
	}

	// A peer ahead of the local origin also produces nothing: the local node is
	// the lagging side and must not push older content.
	ahead := append([]Watermark(nil), peer...)
	ahead = append(ahead, Watermark{Origin: ids[origins-1], Version: Version{Incarnation: 1, Sequence: 2}})
	if got := db.RepairSet(ahead, now); len(got) != 0 {
		t.Fatalf("ahead peer produced %d repairs", len(got))
	}

	// Missing origins are repaired: an empty inventory requests every live origin.
	if got := db.RepairSet(nil, now); len(got) != origins {
		t.Fatalf("empty inventory repaired %d origins, want %d", len(got), origins)
	}
}

func TestRepairSetSkipsExpiredAndKeepsVersionAndBodyAligned(t *testing.T) {
	now := time.Unix(2_000, 0)
	db := New()
	live := bigPrefixEnvelope(t, "live", 1, 32)
	live.Advertisement.ValidForMS = 120_000
	expiring := bigPrefixEnvelope(t, "dead", 1, 32)
	for _, e := range []Envelope{live, expiring} {
		if r, err := db.ApplyOrigin(e, now); err != nil || r.Disposition != Accepted {
			t.Fatalf("seed: %+v %v", r, err)
		}
	}
	later := now.Add(time.Duration(expiring.Advertisement.ValidForMS)*time.Millisecond + time.Millisecond)
	if r, err := db.Expire(later); err != nil || r.Disposition != Expired || len(r.Removed) != 1 {
		t.Fatalf("expire: %+v %v", r, err)
	}

	// The expired origin keeps its high watermark but is not live; RepairSet
	// must not resurrect it into a repair advertisement.
	got := db.RepairSet(nil, later)
	if len(got) != 1 || got[0].Advertisement.Origin != "live" {
		t.Fatalf("expired origin leaked into repairs: %+v", got)
	}

	// Advance the live origin to a newer version and confirm the repair carries
	// the new marker and the new body together, never a cross-version pairing.
	next := live
	next.Advertisement.Version.Sequence = 2
	next.Advertisement.Prefixes = next.Advertisement.Prefixes[:1]
	if r, err := db.ApplyOrigin(next, later); err != nil || r.Disposition != Accepted {
		t.Fatalf("update: %+v %v", r, err)
	}
	oldMark := Watermark{Origin: "live", Version: Version{Incarnation: 1, Sequence: 1}}
	repairs := db.RepairSet([]Watermark{oldMark}, later)
	if len(repairs) != 1 {
		t.Fatalf("want one repair, got %d", len(repairs))
	}
	gotAd := repairs[0].Advertisement
	if gotAd.Version != (Version{Incarnation: 1, Sequence: 2}) || len(gotAd.Prefixes) != 1 {
		t.Fatalf("repair paired version %+v with %d prefixes instead of the v2 body", gotAd.Version, len(gotAd.Prefixes))
	}
}
