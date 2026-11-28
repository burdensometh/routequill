package converge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"routequill/lsdb"
	"routequill/neighbor"
)

type outgoing struct {
	to   neighbor.RouterID
	kind neighbor.MessageKind
	at   time.Time
	data any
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
	if a, ok := d.data.(AdvertisementFrame); ok {
		a.Envelope.AgeMS += max(0, n.clock.Now().Sub(d.at)).Milliseconds()
		if a.Envelope.AgeMS >= a.Envelope.Advertisement.ValidForMS {
			n.counters.dropped.Add(1)
			return
		}
		d.data = a
	}
	body, err := json.Marshal(d.data)
	if err == nil {
		err = n.fabric.Send(d.to, d.kind, body)
	}
	if err != nil {
		n.counters.sendErrors.Add(1)
		return
	}
	n.counters.sent.Add(1)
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
		if session, ok := n.links.Session(p.From); ok && !n.links.AcceptsGreetings(session) {
			// Planned-greeting pause: the remote hello stream is treated as
			// suppressed locally, so this session is not refreshed and lapses
			// into retention on schedule while link-state traffic still flows.
			return nil
		}
		var h neighbor.Hello
		if err := neighbor.DecodeJSON(bytes.NewReader(p.Body), 512, &h); err != nil {
			return err
		}
		change, err := n.links.ReceiveHello(p.From, h, now)
		if err != nil {
			return err
		}
		n.dirtyLocal = n.dirtyLocal || change.GraphChanged()
		if change.RetentionChanged() {
			n.noteRetention(change, false)
		}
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
			if n.breakOnExplicitLinkDown(e.Advertisement) {
				n.dirtyLocal = true
			}
		}
		if rec.Warning != "" {
			n.noteError(errors.New(rec.Warning))
		}
		return nil
	default:
		return fmt.Errorf("unknown control-plane event")
	}
}

// breakOnExplicitLinkDown ends retention early when the peer's accepted
// advertisement explicitly reports the adjacency gone. A retained session is
// held only on the assumption that the peer is briefly unreachable; if the peer
// is in fact reachable and has deliberately withdrawn the link, waiting out the
// retention window would keep forwarding over an edge the peer no longer backs.
//
// Two things keep this from breaking the planned-reconnect case. A paused
// greeting stream never clears the adjacency by itself, so only an omitted link
// triggers it. And the omission must come from the same peer incarnation the
// retained session recorded: a restarted peer publishes a fresh incarnation
// whose first advertisement has no links yet, which is a reconnect in progress,
// not an explicit break.
func (n *Node) breakOnExplicitLinkDown(ad lsdb.Advertisement) bool {
	_, claimed := slices.BinarySearchFunc(ad.Links, n.id, func(l lsdb.Adjacency, id neighbor.RouterID) int {
		return orderID(l.Peer, id)
	})
	if claimed {
		return false
	}
	session, ok := n.links.Session(ad.Origin)
	if !ok || !session.InRetention() || ad.Version.Incarnation != session.Incarnation {
		return false
	}
	change, ok := n.links.BreakRetention(ad.Origin)
	if !ok {
		return false
	}
	n.noteRetention(change, true)
	return true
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
	Changed    bool              `json:"changed"`
	Advertised bool              `json:"advertised"`
	Revision   lsdb.Revision     `json:"revision"`
	Session    *neighbor.Session `json:"session,omitempty"`
	Warning    string            `json:"warning,omitempty"`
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
	if change.Action == "pause" || change.Action == "resume" {
		return n.mutateSession(change)
	}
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

// mutateSession pauses or resumes planned greetings to one peer. Pausing is a
// transient experiment rather than a persistent topology edit, so it is not
// written to local-v1.json: a restart must not silently keep a peer's
// greetings suppressed. The published adjacency is left untouched while
// paused; only the retained expiry, once it lapses, withdraws the edge.
func (n *Node) mutateSession(change LocalChange) (ActionReceipt, error) {
	if change.Peer == "" {
		return ActionReceipt{}, fmt.Errorf("%s requires an adjacent peer", change.Action)
	}
	pause := change.Action == "pause"
	var session neighbor.Session
	changed := false
	if old, ok := n.links.Session(change.Peer); ok {
		changed = old.Paused != pause
	}
	value, err := n.links.SetPaused(change.Peer, pause)
	if err != nil {
		return ActionReceipt{}, err
	}
	session = value.After
	if !pause {
		// A resumed peer hears a fresh greeting immediately; it then refreshes
		// this session on the normal schedule. Resuming never re-enables an
		// explicitly disabled link, so a still-active down keeps it down.
		n.sendHellos()
	}
	return ActionReceipt{Changed: changed, Revision: n.db.Snapshot().Revision(), Session: &session}, nil
}
