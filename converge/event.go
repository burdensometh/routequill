package converge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

type outgoing struct {
	to     neighbor.RouterID
	kind   neighbor.MessageKind
	at     time.Time
	data   any
	body   []byte
	repair bool
}

func (n *Node) inbound(p neighbor.Packet) {
	n.counters.received.Add(1)
	target := n.network
	if p.Kind == neighbor.ProbeReply || p.Kind == neighbor.ProbeRequest {
		target = n.probes
	}
	select {
	case target <- p:
	default:
		n.counters.dropped.Add(1)
	}
}

func (n *Node) probeWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case packet := <-n.probes:
			if err := n.probe.Handle(packet); err != nil {
				n.counters.inputErrors.Add(1)
			}
		}
	}
}

func (n *Node) outbound(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-n.outgoing:
			n.writeOutbound(data)
		}
	}
}

func (n *Node) queue(data outgoing) bool {
	select {
	case n.outgoing <- data:
		return true
	default:
		n.counters.dropped.Add(1)
		return false
	}
}

func (n *Node) writeOutbound(d outgoing) {
	body := d.body
	// Repair accounting is kept on the payload selected from the pinned database
	// snapshot at queue time, so queued and delivered bytes reconcile exactly;
	// the age re-encode below only advances transport metadata.
	selected := len(body)
	if a, ok := d.data.(AdvertisementFrame); ok {
		a.Envelope.AgeMS += max(0, n.clock.Now().Sub(d.at)).Milliseconds()
		if a.Envelope.AgeMS >= a.Envelope.Advertisement.ValidForMS {
			n.counters.dropped.Add(1)
			return
		}
		d.data = a
		// Re-encode so the queued body carries the updated age. Version and
		// content stay pinned to the snapshot selected by RepairSet; only the
		// transport age advances, so no version marker can meet another
		// version's body.
		if b, err := json.Marshal(d.data); err == nil {
			body = b
		}
	}
	var err error
	if body == nil {
		body, err = json.Marshal(d.data)
		selected = len(body)
	}
	if err == nil {
		err = n.fabric.Send(d.to, d.kind, body)
	}
	if err != nil {
		n.counters.sendErrors.Add(1)
		return
	}
	n.counters.sent.Add(1)
	if d.repair {
		n.repairsDelivered.Add(1)
		n.repairBytesDelivered.Add(uint64(selected))
	}
}

func (n *Node) sendHellos() {
	if n.helloSequence == ^uint64(0) {
		return
	}
	n.helloSequence++
	h := neighbor.Hello{Router: n.id, Incarnation: n.local.Load().Incarnation, Sequence: n.helloSequence}
	for _, peer := range n.links.Sessions() {
		if peer.Enabled {
			n.queue(outgoing{to: peer.Peer, kind: neighbor.Greeting, data: h})
		}
	}
}

// OnEvent is called by the router event loop, which owns control-plane mutations.
func (n *Node) OnEvent(p neighbor.Packet, now time.Time) error {
	defer n.copySync()
	switch p.Kind {
	case neighbor.Greeting:
		var h neighbor.Hello
		if err := neighbor.DecodeJSON(bytes.NewReader(p.Body), 512, &h); err != nil {
			return err
		}
		change, err := n.links.ReceiveHello(p.From, h, now)
		if err != nil {
			return err
		}
		n.dirtyLocal = n.dirtyLocal || change.GraphChanged()
		if change.After.Up && change.After.Generation != change.Before.Generation {
			n.inventory(p.From)
		}
		return nil
	case neighbor.Inventory:
		return n.handleInventory(p, now)
	case neighbor.LinkState:
		session, ok := n.links.Session(p.From)
		if !ok || !session.Up {
			return nil
		}
		var frame AdvertisementFrame
		if err := neighbor.DecodeJSON(bytes.NewReader(p.Body), neighbor.MaxMessage, &frame); err != nil {
			return err
		}
		if !matches(session, frame.Scope) {
			n.syncCounts.StaleSession++
			return nil
		}
		e := frame.Envelope
		if e.Advertisement.Origin == n.id {
			return nil
		}
		if err := n.checkScope(e.Advertisement); err != nil {
			return err
		}
		rec, err := n.db.ApplyOrigin(e, now)
		if err != nil {
			return err
		}
		n.count(rec.Disposition)
		if rec.Disposition == lsdb.Conflict {
			return fmt.Errorf("conflicting advertisement for %s at %+v", rec.Origin, rec.Version)
		}
		if rec.Disposition == lsdb.Accepted {
			n.flood(e, p.From, now)
		}
		if rec.Warning != "" {
			n.noteError(errors.New(rec.Warning))
		}
		return nil
	default:
		return fmt.Errorf("unknown control-plane event")
	}
}

func (n *Node) checkScope(a lsdb.Advertisement) error {
	peers, ok := n.allowed[a.Origin]
	if !ok {
		return fmt.Errorf("unknown advertisement origin %s", a.Origin)
	}
	for _, link := range a.Links {
		if _, ok := peers[link.Peer]; !ok {
			return fmt.Errorf("unconfigured adjacency %s–%s", a.Origin, link.Peer)
		}
	}
	return nil
}

func (n *Node) flood(e lsdb.Envelope, except neighbor.RouterID, now time.Time) {
	for _, peer := range n.links.Sessions() {
		if peer.Up && peer.Peer != except {
			n.advertise(peer.Peer, e, now)
		}
	}
}

func (n *Node) publishOrigin(now time.Time) (lsdb.Receipt, error) {
	if n.originSequence == ^uint64(0) {
		return lsdb.Receipt{}, fmt.Errorf("local advertisement sequence exhausted")
	}
	local := n.local.Load()
	ad := lsdb.Advertisement{Origin: n.id, Version: lsdb.Version{Incarnation: local.Incarnation, Sequence: n.originSequence + 1},
		ValidForMS: int64(n.cfg.LifetimeMS), Prefixes: local.Prefixes}
	for _, peer := range n.links.Sessions() {
		if peer.Up {
			ad.Links = append(ad.Links, lsdb.Adjacency{Peer: peer.Peer, Cost: peer.Cost})
		}
	}
	e := lsdb.Envelope{Advertisement: ad}
	rec, err := n.db.ApplyOrigin(e, now)
	if err != nil {
		return lsdb.Receipt{}, err
	}
	if rec.Disposition != lsdb.Accepted {
		return lsdb.Receipt{}, fmt.Errorf("new local advertisement was %s", rec.Disposition)
	}
	n.originSequence++
	n.dirtyLocal = false
	n.lastAdvert = now
	n.flood(e, "", now)
	return rec, nil
}

type ActionReceipt struct {
	Changed    bool          `json:"changed"`
	Advertised bool          `json:"advertised"`
	Revision   lsdb.Revision `json:"revision"`
	Warning    string        `json:"warning,omitempty"`
}

type actionRequest struct {
	ctx    context.Context
	change LocalChange
	result chan actionResult
}

type actionResult struct {
	receipt ActionReceipt
	err     error
}

func (n *Node) Change(ctx context.Context, c LocalChange) (ActionReceipt, error) {
	if !n.initializing.Load() {
		return ActionReceipt{}, fmt.Errorf("router is not running")
	}
	r := actionRequest{ctx: ctx, change: c, result: make(chan actionResult, 1)}
	select {
	case n.actions <- r:
	case <-ctx.Done():
		return ActionReceipt{}, ctx.Err()
	case <-n.closed:
		return ActionReceipt{}, fmt.Errorf("router is closed")
	}
	select {
	case out := <-r.result:
		return out.receipt, out.err
	case <-ctx.Done():
		return ActionReceipt{}, ctx.Err()
	case <-n.closed:
		return ActionReceipt{}, fmt.Errorf("router is closed")
	}
}

func (n *Node) mutate(change LocalChange, now time.Time) (ActionReceipt, error) {
	old := n.local.Load()
	next, changed, err := stageChange(old, change)
	if err != nil {
		return ActionReceipt{}, err
	}
	if !changed {
		return ActionReceipt{Revision: n.db.Snapshot().Revision()}, nil
	}
	ok, err := lsdb.ReplaceJSON(filepath.Join(n.stateDir, localFile), nil, next)
	if !ok {
		return ActionReceipt{}, err
	}
	out := ActionReceipt{Changed: true}
	if err != nil {
		out.Warning = err.Error()
	}
	n.local.Store(next)
	n.dirtyLocal = true
	switch change.Action {
	case "up":
		n.links.SetEnabled(change.Peer, true)
		n.sendHellos()
	case "down":
		n.links.SetEnabled(change.Peer, false)
	case "cost":
		n.links.SetCost(change.Peer, change.Cost)
	}
	rec, err := n.publishOrigin(now)
	if err != nil {
		n.noteError(err)
		out.Warning = fmt.Sprintf("saved locally, advertisement pending: %v", err)
		out.Revision = n.db.Snapshot().Revision()
	} else {
		out.Advertised = true
		out.Revision = rec.Revision
		if rec.Warning != "" {
			out.Warning = rec.Warning
		}
	}
	return out, nil
}
