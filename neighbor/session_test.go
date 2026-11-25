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
