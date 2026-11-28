package fib

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"routequill/lsdb"
	"routequill/neighbor"
	"routequill/route"
)

const ImageName = "fib-v1.json"

var ErrSuperseded = errors.New("FIB plan base changed")

type Plan struct {
	base    uint64
	image   ImageV1
	summary Summary
}

type Summary struct {
	Added        int  `json:"added"`
	Changed      int  `json:"changed"`
	Removed      int  `json:"removed"`
	MetadataOnly bool `json:"metadata_only"`
	NoChange     bool `json:"no_change"`
}

func (p *Plan) Summary() Summary        { return p.summary }
func (p *Plan) Generation() uint64      { return p.image.Generation }
func (p *Plan) Revision() lsdb.Revision { return p.image.Source }

type Receipt struct {
	Generation uint64        `json:"generation"`
	Source     lsdb.Revision `json:"source_revision"`
	Digest     string        `json:"sha256"`
	Summary
	Recovered bool   `json:"recovered,omitempty"`
	Warning   string `json:"warning,omitempty"`
}

type Hooks struct {
	// BeforePublish runs after fsync and before the atomic replacement.
	BeforePublish func(Receipt) error
	// AfterPublish runs after the installed view has switched.
	AfterPublish func(Receipt) error
}

type Store struct {
	router    neighbor.RouterID
	path      string
	hooks     Hooks
	summarize bool
	mu        sync.Mutex
	active    atomic.Pointer[Snapshot]
}

// Open recovers the store for root. When the optional summarize flag
// is true, each committed plan condenses eligible installed prefixes
// with Summarize; the default keeps every selected route as is.
func Open(dir string, root neighbor.RouterID, hooks Hooks, summarize ...bool) (*Store, Receipt, error) {
	if !root.Valid() {
		return nil, Receipt{}, fmt.Errorf("invalid FIB router")
	}
	store := &Store{router: root, hooks: hooks, summarize: len(summarize) > 0 && summarize[0]}
	if dir == "" {
		return store, Receipt{}, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, Receipt{}, err
	}
	store.path = filepath.Join(dir, ImageName)
	file, err := os.Open(store.path)
	if errors.Is(err, os.ErrNotExist) {
		return store, Receipt{}, nil
	}
	if err != nil {
		return nil, Receipt{}, err
	}
	defer file.Close()
	value, err := Restore(file)
	if err != nil {
		return nil, Receipt{}, err
	}
	if value.image.Router != root {
		return nil, Receipt{}, fmt.Errorf("FIB image %s is owned by %s, not %s", store.path, value.image.Router, root)
	}
	store.active.Store(value)
	return store, Receipt{Generation: value.Generation(), Source: value.Source(), Digest: value.Digest(),
		Summary: value.image.Install, Recovered: true}, nil
}

func Restore(reader io.Reader) (*Snapshot, error) {
	var img ImageV1
	if err := neighbor.DecodeJSON(reader, 64<<20, &img); err != nil {
		return nil, fmt.Errorf("read installed v1 FIB: %w", err)
	}
	return snapshot(img)
}

func (s *Store) Snapshot() *Snapshot { return s.active.Load() }

func (s *Store) Lookup(f Flow) (Decision, error) {
	d, err := s.Snapshot().Lookup(f)
	d.Router = s.router
	return d, err
}

func (s *Store) BuildPlan(desired *route.Desired, g *lsdb.GraphView) (*Plan, error) {
	if desired == nil || g == nil || desired.Router != s.router || desired.Revision != g.Revision() {
		return nil, fmt.Errorf("FIB requires desired routes for %s and the same input view", s.router)
	}
	old := s.active.Load()
	routes := desired.Candidates()
	var groups []Group
	if s.summarize {
		routes, groups = Summarize(routes)
	}
	next := &Plan{base: old.Generation(), image: ImageV1{
		Version: 1, Router: s.router, Source: g.Revision(), Watermarks: g.Watermarks(), HashVersion: HashV1,
		Routes: routes, Groups: groups,
	}}
	if old != nil && next.image.Source.View < old.image.Source.View {
		return nil, ErrSuperseded
	}
	var before []route.Candidate
	if old != nil {
		before = old.image.Routes
	}
	mergeRoutes(before, next.image.Routes, func(kind ChangeKind, _, _ *route.Candidate) {
		switch kind {
		case Added:
			next.summary.Added++
		case Removed:
			next.summary.Removed++
		case Changed:
			next.summary.Changed++
		}
	})
	sameRoutes := next.summary.Added+next.summary.Changed+next.summary.Removed == 0
	next.summary.NoChange = old != nil && sameRoutes && next.image.Source == old.Source()
	next.summary.MetadataOnly = old != nil && sameRoutes && !next.summary.NoChange
	if next.summary.NoChange {
		next.image.Generation = old.Generation()
		next.image.Digest = old.Digest()
		return next, nil
	}
	if next.base == ^uint64(0) {
		return nil, fmt.Errorf("FIB generation exhausted")
	}
	next.image.Generation = next.base + 1
	next.image.Install = next.summary
	digest, err := checkDigest(next.image)
	if err != nil {
		return nil, err
	}
	next.image.Digest = digest
	return next, nil
}

func (s *Store) Commit(p *Plan) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p == nil || p.image.Router != s.router {
		return Receipt{}, fmt.Errorf("invalid FIB plan")
	}
	if s.active.Load().Generation() != p.base {
		return Receipt{}, ErrSuperseded
	}
	rec := Receipt{Generation: p.image.Generation, Source: p.image.Source, Digest: p.image.Digest, Summary: p.summary}
	if p.summary.NoChange {
		return rec, nil
	}
	next, err := snapshot(p.image)
	if err != nil {
		return Receipt{}, err
	}
	before := func() error {
		if s.hooks.BeforePublish != nil {
			return s.hooks.BeforePublish(rec)
		}
		return nil
	}
	if s.path != "" {
		ok, err := lsdb.ReplaceJSON(s.path, before, p.image)
		if !ok {
			return Receipt{}, err
		}
		if err != nil {
			rec.Warning = err.Error()
		}
	} else if err := before(); err != nil {
		return Receipt{}, err
	}
	s.active.Store(next)
	if s.hooks.AfterPublish != nil {
		if err := s.hooks.AfterPublish(rec); err != nil {
			rec.Warning = errors.Join(warning(rec.Warning), err).Error()
		}
	}
	return rec, nil
}

func warning(s string) error {
	if s == "" {
		return nil
	}
	return errors.New(s)
}
