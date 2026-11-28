package probe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"

	"routequill/fib"
	"routequill/neighbor"
)

type LinkTable interface {
	// Session reports whether the implicit single-link session is up for the
	// peer. Engine.Links is consulted through LinkUp which carries identity.
	Session(neighbor.RouterID) (neighbor.Session, bool)
}

// LinkResolver is the richer adjacency view a parallel-aware engine needs. A
// table built only for a single implicit link still satisfies LinkTable.
type LinkResolver interface {
	LinkTable
	Link(neighbor.RouterID, neighbor.LinkID) (neighbor.Session, bool)
	PeerUp(neighbor.RouterID) bool
	PeerSession(neighbor.RouterID) (neighbor.Session, bool)
}

type Sender interface {
	Send(neighbor.RouterID, neighbor.MessageKind, []byte) error
}

type pending struct {
	flow   fib.Flow
	digest string
	limit  int
	reply  chan Trace
}

type Engine struct {
	id      neighbor.RouterID
	fib     *fib.Store
	links   LinkTable
	resolve LinkResolver
	send    Sender
	local   NetworkMatch
	hook    func(Hop) error
	mu      sync.Mutex
	pending map[string]pending
}

type Options struct {
	Router     neighbor.RouterID
	FIB        *fib.Store
	Links      LinkTable
	Sender     Sender
	Local      NetworkMatch
	BeforeSend func(Hop) error
}

func New(o Options) (*Engine, error) {
	if !o.Router.Valid() || o.FIB == nil || o.Links == nil || o.Sender == nil || o.Local == nil {
		return nil, fmt.Errorf("probe engine requires local router, FIB, links and endpoint")
	}
	e := &Engine{id: o.Router, fib: o.FIB, links: o.Links, send: o.Sender,
		local: o.Local, hook: o.BeforeSend, pending: make(map[string]pending)}
	e.resolve, _ = o.Links.(LinkResolver)
	return e, nil
}

// LinkUp reports whether the selected first hop is reachable. With an explicit
// link identity the exact session is required; otherwise any live session to
// the peer will do.
func (e *Engine) LinkUp(peer neighbor.RouterID, link neighbor.LinkID) bool {
	if e.resolve != nil {
		if link != "" {
			s, ok := e.resolve.Link(peer, link)
			return ok && s.Up
		}
		return e.resolve.PeerUp(peer)
	}
	if link != "" {
		return false
	}
	s, ok := e.links.Session(peer)
	return ok && s.Up
}

func (e *Engine) linkGeneration(peer neighbor.RouterID, link neighbor.LinkID) uint64 {
	if e.resolve != nil {
		if link != "" {
			if s, ok := e.resolve.Link(peer, link); ok && s.Up {
				return s.Generation
			}
			return 0
		}
		if s, ok := e.resolve.PeerSession(peer); ok && s.Up {
			return s.Generation
		}
		return 0
	}
	if s, ok := e.links.Session(peer); ok && s.Up {
		return s.Generation
	}
	return 0
}

func (e *Engine) Send(ctx context.Context, f fib.Flow, limit int, payload []byte) (Trace, error) {
	f, err := f.Normalize()
	if err != nil {
		return Trace{}, err
	}
	if limit < 1 || limit > MaxHops || len(payload) > MaxPayload {
		return Trace{}, fmt.Errorf("invalid probe limit or payload size")
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return Trace{}, err
	}
	id := hex.EncodeToString(raw[:])
	p := pending{flow: f, digest: digest(payload), limit: limit, reply: make(chan Trace, 1)}
	e.mu.Lock()
	if len(e.pending) >= MaxPending {
		e.mu.Unlock()
		return Trace{}, fmt.Errorf("probe capacity reached")
	}
	e.pending[id] = p
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.pending, id)
		e.mu.Unlock()
	}()
	r := Request{Version: 1, Origin: e.id, ID: id, Flow: f, Limit: limit, Payload: payload}
	if err := ctx.Err(); err != nil {
		return Trace{}, err
	}
	if err := e.ForwardOne("", r); err != nil {
		return Trace{}, err
	}
	select {
	case t := <-p.reply:
		return t, nil
	case <-ctx.Done():
		return Trace{}, ctx.Err()
	}
}

func (e *Engine) Handle(packet neighbor.Packet) error {
	switch packet.Kind {
	case neighbor.ProbeRequest:
		req, err := decode[Request](packet.Body)
		if err != nil {
			return err
		}
		if len(req.Hops) == 0 {
			return fmt.Errorf("probe request has no recorded hops")
		}
		last := req.Hops[len(req.Hops)-1]
		if last.Router != packet.From || last.Decision.NextHop != e.id {
			return fmt.Errorf("probe did not come from its recorded previous hop")
		}
		return e.ForwardOne(packet.From, req)
	case neighbor.ProbeReply:
		trace, err := decode[Trace](packet.Body)
		if err != nil {
			return err
		}
		if err := checkTrace(trace, packet.From); err != nil {
			return err
		}
		return e.accept(trace)
	default:
		return fmt.Errorf("unexpected probe packet")
	}
}

func (e *Engine) ForwardOne(from neighbor.RouterID, p Request) error {
	if err := checkRequest(p); err != nil {
		return err
	}
	if len(p.Hops) >= p.Limit {
		return fmt.Errorf("received probe beyond hop limit")
	}
	pick, err := e.fib.Lookup(p.Flow)
	if err != nil {
		return err
	}
	// Link records the identified adjacency this request arrived on, which is
	// the previous hop's selected outgoing link. The origin has no ingress link.
	ingress := neighbor.LinkID("")
	if from != "" {
		ingress = p.Hops[len(p.Hops)-1].Decision.NextLink
	}
	hop := Hop{Router: e.id, Previous: from, Link: ingress, Decision: pick}
	if pick.NextHop != "" {
		hop.Session = e.linkGeneration(pick.NextHop, pick.NextLink)
	}
	p.Hops = append(p.Hops, hop)
	if from != "" && !e.LinkUp(from, ingress) {
		return e.finish(p, LinkDown, "ingress adjacency is unavailable")
	}
	switch {
	case !pick.Found:
		return e.finish(p, NoRoute, "no matching installed prefix")
	case pick.Local && e.local(p.Flow.Destination):
		return e.finish(p, Delivered, "")
	case pick.Local:
		return e.finish(p, NoEndpoint, "local endpoint no longer accepts this destination")
	case len(p.Hops) >= p.Limit:
		return e.finish(p, HopsExceeded, "hop limit reached")
	case hop.Session == 0:
		return e.finish(p, LinkDown, "selected link is unavailable")
	}
	if e.hook != nil {
		if err := e.hook(hop); err != nil {
			return e.finish(p, LinkDown, err.Error())
		}
	}
	body, err := encode(p)
	if err != nil {
		return err
	}
	if err := e.send.Send(pick.NextHop, neighbor.ProbeRequest, body); err != nil {
		return e.finish(p, LinkDown, err.Error())
	}
	return nil
}

func (e *Engine) finish(p Request, out Outcome, detail string) error {
	t := Trace{Version: 1, ID: p.ID, Origin: p.Origin, At: e.id, Result: out,
		Flow: p.Flow, Digest: digest(p.Payload), Hops: p.Hops, Detail: detail}
	if p.Origin == e.id {
		return e.accept(t)
	}
	body, err := encode(t)
	if err != nil {
		return err
	}
	return e.send.Send(p.Origin, neighbor.ProbeReply, body)
}

func (e *Engine) accept(t Trace) error {
	if t.Origin != e.id {
		return fmt.Errorf("probe return belongs to a different origin")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	p, ok := e.pending[t.ID]
	if !ok {
		return nil
	}
	if t.Flow != p.flow || t.Digest != p.digest || len(t.Hops) > p.limit {
		return fmt.Errorf("probe return does not match the pending request")
	}
	select {
	case p.reply <- t:
	default:
	}
	return nil
}
