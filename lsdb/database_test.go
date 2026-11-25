package lsdb

import (
	"bytes"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"routequill/neighbor"
)

func testEnvelope(id neighbor.RouterID, seq uint64, links ...Adjacency) Envelope {
	return Envelope{Advertisement: Advertisement{
		Origin: id, Version: Version{Incarnation: 1, Sequence: seq}, ValidForMS: 1000, Links: links,
		Prefixes: []neighbor.Prefix{{Network: netip.MustParsePrefix("198.51.100.0/24")}},
	}}
}

func receive(t testing.TB, db *Database, e Envelope, at time.Time, want Disposition) Receipt {
	t.Helper()
	r, err := db.ApplyOrigin(e, at)
	if err != nil || r.Disposition != want {
		t.Fatalf("got %+v %v, want %s", r, err, want)
	}
	return r
}

func TestReciprocityRevisionAndHighWater(t *testing.T) {
	now := time.Unix(150, 0)
	d := New()
	a := testEnvelope("A", 1, Adjacency{"B", 3})
	b := testEnvelope("B", 1, Adjacency{"A", 9})
	first := receive(t, d, a, now, Accepted)
	if len(d.Snapshot().Edges()) != 0 {
		t.Fatal("unilateral claim became an edge")
	}
	second := receive(t, d, b, now, Accepted)
	if !reflect.DeepEqual(d.Snapshot().Edges(), []Edge{{"A", "B", 3}, {"B", "A", 9}}) {
		t.Fatalf("bad directed graph: %+v", d.Snapshot().Edges())
	}
	if second.Revision.Graph == first.Revision.Graph {
		t.Fatal("edge revision did not advance")
	}
	b.Advertisement.Links[0].Cost = 5
	receive(t, d, b, now, Conflict)
	if d.Snapshot().Revision() != second.Revision {
		t.Fatal("conflict advanced revision")
	}
	b.Advertisement.Version.Sequence++
	saved := d.Snapshot()
	receive(t, d, b, now, Accepted)
	if saved.Outgoing("B")[0].Cost != 9 || d.Snapshot().Outgoing("B")[0].Cost != 5 {
		t.Fatal("versioned graph shares changed values")
	}
	removal, err := d.Expire(now.Add(time.Second))
	if err != nil || len(removal.Removed) != 2 || len(d.Snapshot().Nodes()) != 0 {
		t.Fatalf("expire: %+v %v", removal, err)
	}
	receive(t, d, b, now.Add(2*time.Second), Duplicate)
	b.Advertisement.Version.Sequence--
	receive(t, d, b, now.Add(2*time.Second), Stale)
	if len(d.Snapshot().Prefixes()) != 0 {
		t.Fatal("expired advertisement was revived")
	}
}

func TestUnconfirmedJournalTailAndReplay(t *testing.T) {
	now := time.Unix(100, 0)
	dir := t.TempDir()
	var reject bool
	d, err := Open(dir, JournalHooks{BeforeConfirm: func(cp Checkpoint) error {
		if reject {
			return errors.New("controlled failure after frame sync")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	e := testEnvelope("A", 1, Adjacency{"B", 3})
	start := receive(t, d, e, now, Accepted)
	reject = true
	e.Advertisement.Version.Sequence++
	if _, err := d.ApplyOrigin(e, now); err == nil {
		t.Fatal("expected failed checkpoint")
	}
	if d.Snapshot().Revision() != start.Revision {
		t.Fatal("unconfirmed view was exposed")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(dir, JournalHooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.Snapshot().Revision() != start.Revision {
		t.Fatal("reopen included unconfirmed work")
	}
	receive(t, d, e, now, Accepted)
	b, err := os.ReadFile(filepath.Join(dir, JournalName))
	if err != nil {
		t.Fatal(err)
	}
	r, cp, err := ReplayV1(bytes.NewReader(b))
	if err != nil || cp.Index != 2 || r.Snapshot().Revision() != d.Snapshot().Revision() {
		t.Fatalf("replay %+v %v", cp, err)
	}
	report, err := Audit(bytes.NewReader(b), 1, 2)
	if err != nil || len(report.Events) != 2 || report.Events[1].Origin != "A" {
		t.Fatalf("audit %+v %v", report, err)
	}
	if _, _, err := ReplayV1(bytes.NewReader(b[:len(b)-1])); err == nil {
		t.Fatal("truncated terminal line was accepted")
	}
}
