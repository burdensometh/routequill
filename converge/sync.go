package converge

import (
	"bytes"
	"fmt"
	"slices"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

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
	InventoriesSent     uint64 `json:"inventories_sent"`
	InventoriesReceived uint64 `json:"inventories_received"`
	RepairsQueued       uint64 `json:"repairs_queued"`
	StaleSession        uint64 `json:"stale_session_messages"`
	Accepted            uint64 `json:"accepted"`
	Duplicate           uint64 `json:"duplicate"`
	Stale               uint64 `json:"stale"`
	Conflict            uint64 `json:"conflict"`
	Expired             uint64 `json:"expired"`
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

// peerMatches accepts a relayed message from any live session of the peer.
// Advertisements and inventories are peer-level, so a reopened parallel link
// with an older greeting still accepts a message stamped for a sibling link.
func (n *Node) peerMatches(peer neighbor.RouterID, stamp Scope) bool {
	return n.links.AnyScope(peer, func(s neighbor.Session) bool { return matches(s, stamp) })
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
	n.syncView.Store(&OriginsStatus{Sync: n.syncCounts, Scope: n.scope()})
}

func (n *Node) inventory(to neighbor.RouterID) {
	value := InventoryFrame{Scope: n.scope(), Watermarks: n.db.Snapshot().Watermarks()}
	if n.queue(outgoing{to: to, kind: neighbor.Inventory, data: value}) {
		n.syncCounts.InventoriesSent++
	}
}

func (n *Node) advertise(to neighbor.RouterID, ad lsdb.Envelope, now time.Time) bool {
	value := AdvertisementFrame{Scope: n.scope(), Envelope: ad}
	return n.queue(outgoing{to: to, kind: neighbor.LinkState, at: now, data: value})
}

func (n *Node) syncAll() {
	for _, peer := range n.links.Peers(true) {
		n.inventory(peer)
	}
}

func (n *Node) handleInventory(p neighbor.Packet, now time.Time) error {
	if !n.links.PeerUp(p.From) {
		return nil
	}
	var frame InventoryFrame
	if err := neighbor.DecodeJSON(bytes.NewReader(p.Body), 2<<20, &frame); err != nil {
		return err
	}
	if !n.peerMatches(p.From, frame.Scope) {
		n.syncCounts.StaleSession++
		return nil
	}
	if err := n.checkInventory(frame.Watermarks); err != nil {
		return err
	}
	n.syncCounts.InventoriesReceived++
	for _, mine := range n.db.Advertisements(now) {
		ad := mine.Advertisement
		i, found := slices.BinarySearchFunc(frame.Watermarks, ad.Origin, func(w lsdb.Watermark, id neighbor.RouterID) int {
			return orderID(w.Origin, id)
		})
		if found && ad.Version.Compare(frame.Watermarks[i].Version) <= 0 {
			continue
		}
		if n.advertise(p.From, mine, now) {
			n.syncCounts.RepairsQueued++
		}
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
