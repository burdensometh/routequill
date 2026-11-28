package neighbor

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"
)

func TestSessionSequenceAndExpiry(t *testing.T) {
	now := time.Unix(100, 0)
	table := New(map[RouterID]uint32{"B": 10}, time.Second)
	greeting := Hello{Router: "B", Incarnation: 3, Sequence: 9}
	first, err := table.ReceiveHello("B", greeting, now)
	if err != nil || !first.After.Up || first.After.Generation != 1 {
		t.Fatalf("first: %+v %v", first, err)
	}
	if changes := table.AdvanceTime(now.Add(time.Second)); len(changes) != 1 || changes[0].After.Up {
		t.Fatalf("boundary expiry: %+v", changes)
	}
	if stale, err := table.ReceiveHello("B", greeting, now.Add(2*time.Second)); err != nil || stale.After.Up {
		t.Fatalf("late greeting revived session: %+v %v", stale, err)
	}
	greeting.Incarnation++
	greeting.Sequence = 1
	if next, err := table.ReceiveHello("B", greeting, now.Add(2*time.Second)); err != nil || next.After.Generation != 2 {
		t.Fatalf("new incarnation: %+v %v", next, err)
	}
}

func TestRetentionKeepsEdgeUntilDeadline(t *testing.T) {
	now := time.Unix(200, 0)
	table := New(map[RouterID]uint32{"B": 10}, time.Second, 3*time.Second)
	greeting := Hello{Router: "B", Incarnation: 3, Sequence: 9}
	if _, err := table.ReceiveHello("B", greeting, now); err != nil {
		t.Fatal(err)
	}
	// Hold lapses at +1s; the session enters retention and stays up.
	changes := table.AdvanceTime(now.Add(time.Second))
	if len(changes) != 1 || !changes[0].After.Up || !changes[0].After.InRetention() {
		t.Fatalf("expected retention entry: %+v", changes)
	}
	if got, _ := table.Session("B"); !got.InRetention() || !got.RetainUntil.Equal(now.Add(4*time.Second)) {
		t.Fatalf("retained session: %+v", got)
	}
	// Still retained before the retention deadline.
	if changes := table.AdvanceTime(now.Add(3 * time.Second)); len(changes) != 0 {
		t.Fatalf("retention ended early: %+v", changes)
	}
	// Deadline passes without a greeting: the edge is withdrawn.
	changes = table.AdvanceTime(now.Add(4 * time.Second))
	if len(changes) != 1 || changes[0].After.Up || changes[0].After.InRetention() {
		t.Fatalf("expected retention expiry: %+v", changes)
	}
}

func TestTimelyReconnectClearsRetentionWithoutNewGeneration(t *testing.T) {
	now := time.Unix(300, 0)
	table := New(map[RouterID]uint32{"B": 10}, time.Second, 5*time.Second)
	greeting := Hello{Router: "B", Incarnation: 3, Sequence: 9}
	if _, err := table.ReceiveHello("B", greeting, now); err != nil {
		t.Fatal(err)
	}
	if changes := table.AdvanceTime(now.Add(time.Second)); len(changes) != 1 || !changes[0].After.InRetention() {
		t.Fatalf("retention entry: %+v", changes)
	}
	before, _ := table.Session("B")
	greeting.Sequence++
	change, err := table.ReceiveHello("B", greeting, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if change.After.InRetention() || !change.After.Up {
		t.Fatalf("reconnect did not clear retention: %+v", change.After)
	}
	if change.After.Generation != before.Generation {
		t.Fatalf("timely reconnect forced a new generation: %d -> %d", before.Generation, change.After.Generation)
	}
	if change.After.FirstSequence != before.FirstSequence {
		t.Fatalf("timely reconnect reset first greeting sequence")
	}
}

func TestExplicitDisableNeverRetains(t *testing.T) {
	now := time.Unix(400, 0)
	table := New(map[RouterID]uint32{"B": 10}, time.Second, 5*time.Second)
	if _, err := table.ReceiveHello("B", Hello{Router: "B", Incarnation: 1, Sequence: 1}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := table.SetEnabled("B", false); err != nil {
		t.Fatal(err)
	}
	if changes := table.AdvanceTime(now.Add(10 * time.Second)); len(changes) != 0 {
		t.Fatalf("disabled link entered retention: %+v", changes)
	}
	// Re-enabling does not revive the session without a fresh greeting.
	if got, _ := table.Session("B"); got.Up || got.InRetention() {
		t.Fatalf("disabled link came back up: %+v", got)
	}
}

func TestBreakRetentionEndsImmediately(t *testing.T) {
	now := time.Unix(500, 0)
	table := New(map[RouterID]uint32{"B": 10}, time.Second, 10*time.Second)
	if _, err := table.ReceiveHello("B", Hello{Router: "B", Incarnation: 1, Sequence: 1}, now); err != nil {
		t.Fatal(err)
	}
	if changes := table.AdvanceTime(now.Add(time.Second)); len(changes) != 1 || !changes[0].After.InRetention() {
		t.Fatalf("retention entry: %+v", changes)
	}
	change, ok := table.BreakRetention("B")
	if !ok || change.After.Up {
		t.Fatalf("explicit break did not end retention: %+v", change.After)
	}
	if _, ok := table.BreakRetention("B"); ok {
		t.Fatal("second break of a non-retained session succeeded")
	}
}

func TestUnixFabricJoinsActualFragments(t *testing.T) {
	dir := t.TempDir()
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	routers := []Router{{ID: "A"}, {ID: "B"}}
	a, err := OpenFabric(dir, "A", routers)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := OpenFabric(dir, "B", routers)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	body := bytes.Repeat([]byte("routequill-lab-fragment"), 6000)
	received := make(chan Packet, 1)
	go b.Receive(func(p Packet) { received <- p })
	if err := a.Send("B", LinkState, body); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		if got.From != "A" || got.Kind != LinkState || !bytes.Equal(got.Body, body) {
			t.Fatalf("message identity or body changed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("complete message was not delivered")
	}
}
