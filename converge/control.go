package converge

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/probe"
	"routequill/route"
	"routequill/spf"
)

type Control struct {
	Node *Node
}

type GraphReport struct {
	Revision   lsdb.Revision          `json:"revision"`
	Nodes      []neighbor.RouterID    `json:"nodes"`
	Edges      []lsdb.Edge            `json:"edges"`
	Prefixes   []lsdb.AnnouncedPrefix `json:"prefixes"`
	Watermarks []lsdb.Watermark       `json:"watermarks"`
}

type PathReport struct {
	Revision  lsdb.Revision `json:"revision"`
	Path      spf.Path      `json:"path"`
	Witnesses []spf.Witness `json:"witnesses"`
}

type PrefixReport struct {
	Revision lsdb.Revision `json:"revision"`
	Choice   route.Choice  `json:"choice"`
}

type ProbeInput struct {
	Flow    fib.Flow `json:"flow"`
	Limit   int      `json:"limit"`
	Payload []byte   `json:"payload"`
}

type Failure struct {
	Error string `json:"error"`
}

func (c Control) Listen() (net.Listener, error) {
	path := c.Node.ControlPath()
	if len(path) > 103 {
		return nil, fmt.Errorf("control socket path too long")
	}
	if err := neighbor.RemoveStaleSocket(path); err != nil {
		return nil, err
	}
	mode := &net.UnixAddr{Name: path, Net: "unix"}
	return net.ListenUnix("unix", mode)
}

func (c Control) Server() *http.Server {
	return &http.Server{Handler: c, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 16 * time.Second, IdleTimeout: 8 * time.Second, MaxHeaderBytes: 4096}
}

func (c Control) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	switch r.URL.Path {
	case "/v1/status":
		if requireMethod(w, r, http.MethodGet) {
			answer(w, c.Node.Status())
		}
	case "/v1/origins":
		if requireMethod(w, r, http.MethodGet) {
			answer(w, c.Node.Advertisements())
		}
	case "/v1/fib":
		if requireMethod(w, r, http.MethodGet) {
			answer(w, c.Node.Installed())
		}
	case "/v1/fibv2":
		if requireMethod(w, r, http.MethodGet) {
			answer(w, c.Node.InstalledV2())
		}
	case "/v1/graph":
		if !requireMethod(w, r, http.MethodGet) {
			return
		}
		g := c.Node.Graph()
		answer(w, GraphReport{Revision: g.Revision(), Nodes: g.Nodes(), Edges: g.Edges(), Prefixes: g.Prefixes(), Watermarks: g.Watermarks()})
	case "/v1/path", "/v1/prefix":
		if requireMethod(w, r, http.MethodGet) {
			c.explain(w, r)
		}
	case "/v1/change":
		in, ok := controlBody[LocalChange](w, r)
		if !ok {
			return
		}
		rec, err := c.Node.Change(r.Context(), in)
		if err != nil {
			fail(w, http.StatusConflict, err.Error())
			return
		}
		answer(w, rec)
	case "/v1/probe":
		in, ok := controlBody[ProbeInput](w, r)
		if !ok {
			return
		}
		ctx, cancel := bounded(r, 5*time.Second)
		defer cancel()
		rec, err := c.Node.Probe(ctx, in.Flow, in.Limit, in.Payload)
		if err != nil {
			fail(w, http.StatusConflict, err.Error())
			return
		}
		answer(w, rec)
	case "/v1/lookup":
		in, ok := controlBody[fib.Flow](w, r)
		if !ok {
			return
		}
		value, err := c.Node.Lookup(in)
		if err != nil {
			fail(w, http.StatusBadRequest, err.Error())
			return
		}
		answer(w, value)
	case "/v1/verify":
		in, ok := controlBody[probe.CheckRequest](w, r)
		if !ok {
			return
		}
		ctx, cancel := bounded(r, 10*time.Second)
		defer cancel()
		rec, err := c.Node.Verify(ctx, in)
		if err != nil {
			fail(w, http.StatusConflict, err.Error())
			return
		}
		answer(w, rec)
	default:
		fail(w, http.StatusNotFound, "unknown local control endpoint")
	}
}

func (c Control) explain(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/path" {
		id := neighbor.RouterID(r.URL.Query().Get("router"))
		if !id.Valid() {
			fail(w, http.StatusBadRequest, "invalid target router")
			return
		}
		p, rev, err := c.Node.ExplainProof(id)
		if err != nil {
			fail(w, http.StatusNotFound, err.Error())
			return
		}
		answer(w, PathReport{Revision: rev, Path: p.Path, Witnesses: p.Witnesses})
		return
	}
	p, err := neighbor.ParseNetwork(r.URL.Query().Get("network"))
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	choice, rev, err := c.Node.ExplainPrefix(p)
	if err != nil {
		fail(w, http.StatusNotFound, err.Error())
		return
	}
	answer(w, PrefixReport{Revision: rev, Choice: choice})
}

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	fail(w, http.StatusMethodNotAllowed, "expected "+method)
	return false
}

func controlBody[T any](w http.ResponseWriter, r *http.Request) (T, bool) {
	var value T
	if !requireMethod(w, r, http.MethodPost) {
		return value, false
	}
	if r.Header.Get("Content-Type") != "application/json" {
		fail(w, http.StatusUnsupportedMediaType, "expected application/json")
		return value, false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
	if err := neighbor.DecodeJSON(r.Body, 256<<10, &value); err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return value, false
	}
	return value, true
}

func answer(w http.ResponseWriter, data any) {
	json.NewEncoder(w).Encode(data)
}

func fail(w http.ResponseWriter, status int, message string) {
	w.WriteHeader(status)
	answer(w, Failure{Error: message})
}

func ControlSocket(dir string, id neighbor.RouterID) (string, error) {
	if dir == "" || !id.Valid() {
		return "", fmt.Errorf("fabric directory and router are required")
	}
	return filepath.Abs(neighbor.Address(dir, id, "ctl"))
}
