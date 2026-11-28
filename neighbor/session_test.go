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

func TestParallelLinkSessionsAreIndependent(t *testing.T) {
	now := time.Unix(200, 0)
	table := NewLinks(map[LinkKey]uint32{
		{Peer: "B", Link: "l1"}: 5,
		{Peer: "B", Link: "l2"}: 5,
	}, time.Second)
	greeting := Hello{Router: "B", Incarnation: 4, Sequence: 10}
	changes, err := table.ReceiveHelloLinks("B", greeting, now)
	if err != nil || len(changes) != 2 {
		t.Fatalf("greeting: %+v %v", changes, err)
	}
	for _, c := range changes {
		if !c.After.Up || c.After.Generation != 1 {
			t.Fatalf("link %q did not come up: %+v", c.After.Link, c)
		}
	}
	// Closing l1 must leave l2 up.
	closed, err := table.SetLinkEnabled("B", "l1", false)
	if err != nil || !closed.GraphChanged() || closed.After.Up {
		t.Fatalf("close l1: %+v %v", closed, err)
	}
	if s, ok := table.Link("B", "l2"); !ok || !s.Up {
		t.Fatalf("l2 was disturbed: %+v", s)
	}
	// A duplicate greeting cannot revive an administratively closed link.
	dup, err := table.ReceiveHelloLinks("B", greeting, now.Add(time.Second/2))
	if err != nil || len(dup) != 0 {
		t.Fatalf("duplicate greeting: %+v %v", dup, err)
	}
	if s, _ := table.Link("B", "l1"); s.Up {
		t.Fatal("closed link revived on duplicate greeting")
	}
	// The surviving sibling still accepts a newer greeting.
	if _, err := table.ReceiveHelloLinks("B", Hello{Router: "B", Incarnation: 4, Sequence: 11}, now.Add(time.Second/2)); err != nil {
		t.Fatal(err)
	}
	if s, _ := table.Link("B", "l2"); !s.Up || s.Sequence != 11 {
		t.Fatalf("l2 did not refresh: %+v", s)
	}
	if s, _ := table.Link("B", "l1"); s.Up {
		t.Fatal("closed link came back with the peer's newer greeting")
	}
	// Expiry only touches live sessions.
	for _, c := range table.AdvanceTime(now.Add(2 * time.Second)) {
		if c.After.Link == "l1" {
			t.Fatal("expiry reported the administratively closed link")
		}
	}
}

func TestConfigParallelLinks(t *testing.T) {
	base := Config{Version: 1, HelloMS: 30, HoldMS: 180, RefreshMS: 300, LifetimeMS: 900,
		Routers: []Router{{ID: "A"}, {ID: "B"}}}
	// Two links between A and B without identities are ambiguous.
	bad := base
	bad.Links = []Link{
		{A: "A", B: "B", AToB: 1, BToA: 1},
		{A: "A", B: "B", AToB: 2, BToA: 2},
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("parallel links without identity were accepted")
	}
	// With identities they are distinct configured adjacencies.
	good := base
	good.Links = []Link{
		{A: "A", B: "B", ID: "l1", AToB: 1, BToA: 3},
		{A: "A", B: "B", ID: "l2", AToB: 2, BToA: 4},
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("valid parallel links rejected: %v", err)
	}
	ab := good.Adjacent("A")
	if len(ab) != 2 || ab[LinkKey{Peer: "B", Link: "l1"}] != 1 || ab[LinkKey{Peer: "B", Link: "l2"}] != 2 {
		t.Fatalf("A directed costs %+v", ab)
	}
	ba := good.Adjacent("B")
	if ba[LinkKey{Peer: "A", Link: "l1"}] != 3 || ba[LinkKey{Peer: "A", Link: "l2"}] != 4 {
		t.Fatalf("B directed costs %+v", ba)
	}
	// A repeated identity on the same pair is still rejected.
	dup := base
	dup.Links = []Link{
		{A: "A", B: "B", ID: "l1", AToB: 1, BToA: 1},
		{A: "A", B: "B", ID: "l1", AToB: 2, BToA: 2},
	}
	if err := dup.Validate(); err == nil {
		t.Fatal("duplicate link identity was accepted")
	}
}
