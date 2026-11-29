package converge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

// inventoryRequest hands an operator- or test-driven inventory to the event
// loop so sync counters stay single-goroutine.
type inventoryRequest struct {
	peer neighbor.RouterID
	done chan struct{}
}

// Scope attaches a relayed advertisement to the immediate peer session. Its
// originating router and version continue to be evaluated by the LSDB.
type Scope struct {
	Boot     uint64 `json:"sender_incarnation"`
	Greeting uint64 `json:"sender_greeting"`
}

type AdvertisementFrame struct {
	Scope    Scope         `json:"scope"`
	Envelope lsdb.Envelope `json:"envelope"`
}

type InventoryFrame struct {
	Scope      Scope            `json:"scope"`
	Watermarks []lsdb.Watermark `json:"high_water"`
}

type SyncView struct {
	InventoriesSent      uint64 `json:"inventories_sent"`
	InventoriesReceived  uint64 `json:"inventories_received"`
	RepairsQueued        uint64 `json:"repairs_queued"`
	RepairBytesQueued    uint64 `json:"repair_bytes_queued"`
	RepairsDelivered     uint64 `json:"repairs_delivered"`
	RepairBytesDelivered uint64 `json:"repair_bytes_delivered"`
	StaleSession         uint64 `json:"stale_session_messages"`
	Accepted             uint64 `json:"accepted"`
	Duplicate            uint64 `json:"duplicate"`
	Stale                uint64 `json:"stale"`
	Conflict             uint64 `json:"conflict"`
	Expired              uint64 `json:"expired"`
}

type OriginsStatus struct {
	Scope     Scope            `json:"session_scope"`
	Available []lsdb.Watermark `json:"available"`
	Sync      SyncView         `json:"sync"`
}

func (n *Node) scope() Scope {
	return Scope{Boot: n.local.Load().Incarnation, Greeting: n.helloSequence}
}

func matches(s neighbor.Session, stamp Scope) bool {
	return s.Up && stamp.Boot == s.Incarnation && stamp.Greeting >= s.FirstSequence && stamp.Greeting != 0
}

func (n *Node) Advertisements() OriginsStatus {
	mark := n.db.Snapshot().Watermarks()
	sync := n.syncView.Load()
	out := OriginsStatus{Available: mark}
	if sync != nil {
		out.Sync = sync.Sync
		out.Scope = sync.Scope
	}
	return out
}

func (n *Node) count(event lsdb.Disposition) {
	switch event {
	case lsdb.Accepted:
		n.syncCounts.Accepted++
	case lsdb.Duplicate:
		n.syncCounts.Duplicate++
	case lsdb.Stale:
		n.syncCounts.Stale++
	case lsdb.Conflict:
		n.syncCounts.Conflict++
	case lsdb.Expired:
		n.syncCounts.Expired++
	}
}

func (n *Node) copySync() {
	n.syncCounts.RepairsDelivered = n.repairsDelivered.Load()
	n.syncCounts.RepairBytesDelivered = n.repairBytesDelivered.Load()
	n.syncView.Store(&OriginsStatus{Sync: n.syncCounts, Scope: n.scope()})
}

func (n *Node) inventory(to neighbor.RouterID) {
	value := InventoryFrame{Scope: n.scope(), Watermarks: n.db.Snapshot().Watermarks()}
	if n.queue(outgoing{to: to, kind: neighbor.Inventory, data: value}) {
		n.syncCounts.InventoriesSent++
	}
}

// RequestInventory schedules an inventory on the event loop, keeping access to
// the event-loop-owned sync counters off caller goroutines.
func (n *Node) RequestInventory(ctx context.Context, to neighbor.RouterID) error {
	req := inventoryRequest{peer: to, done: make(chan struct{}, 1)}
	select {
	case n.inventoryRequests <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.closed:
		return fmt.Errorf("router is closed")
	}
	select {
	case <-req.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.closed:
		return fmt.Errorf("router is closed")
	}
}

func (n *Node) advertise(to neighbor.RouterID, ad lsdb.Envelope, now time.Time) bool {
	value := AdvertisementFrame{Scope: n.scope(), Envelope: ad}
	return n.queue(outgoing{to: to, kind: neighbor.LinkState, at: now, data: value})
}

// queueRepair accounts the exact wire payload selected by RepairSet. The body
// is marshaled here, on the event loop, while the database view is still the
// one the selection ran against; the outbound worker may re-encode only the
// transport age, so an update arriving before transmission cannot splice in
// newer content or pair another version's body with this marker.
func (n *Node) queueRepair(to neighbor.RouterID, ad lsdb.Envelope, now time.Time) ([]byte, bool) {
	frame := AdvertisementFrame{Scope: n.scope(), Envelope: ad}
	body, err := json.Marshal(frame)
	if err != nil {
		return nil, false
	}
	ok := n.queue(outgoing{to: to, kind: neighbor.LinkState, at: now, data: frame, body: body, repair: true})
	return body, ok
}

func (n *Node) syncAll() {
	for _, s := range n.links.Sessions() {
		if s.Up {
			n.inventory(s.Peer)
		}
	}
}

func (n *Node) handleInventory(p neighbor.Packet, now time.Time) error {
	session, ok := n.links.Session(p.From)
	if !ok || !session.Up {
		return nil
	}
	var frame InventoryFrame
	if err := neighbor.DecodeJSON(bytes.NewReader(p.Body), 2<<20, &frame); err != nil {
		return err
	}
	if !matches(session, frame.Scope) {
		n.syncCounts.StaleSession++
		return nil
	}
	if err := n.checkInventory(frame.Watermarks); err != nil {
		return err
	}
	n.syncCounts.InventoriesReceived++
	// RepairSet decides which origins lag and materializes their content in one
	// locked database view: only missing or behind, still-live origins come back,
	// so a nearly synchronized inventory costs just the one lagging advertisement.
	repairs := n.db.RepairSet(frame.Watermarks, now)
	for _, ad := range repairs {
		body, queued := n.queueRepair(p.From, ad, now)
		if !queued {
			continue
		}
		n.syncCounts.RepairsQueued++
		n.syncCounts.RepairBytesQueued += uint64(len(body))
	}
	return nil
}

func (n *Node) checkInventory(marks []lsdb.Watermark) error {
	if len(marks) > len(n.allowed) {
		return fmt.Errorf("inventory exceeds topology owners")
	}
	for i, w := range marks {
		if _, ok := n.allowed[w.Origin]; !ok || !w.Version.Valid() ||
			(i > 0 && marks[i-1].Origin >= w.Origin) {
			return fmt.Errorf("invalid inventory entry %d", i+1)
		}
	}
	return nil
}
