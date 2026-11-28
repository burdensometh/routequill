package fib

import (
	"bytes"
	"encoding/json"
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

// ImageName is the legacy inline first-hop image. It remains readable forever
// and is never overwritten once the v2 group image is in use.
const ImageName = "fib-v1.json"

var ErrSuperseded = errors.New("FIB plan base changed")

type Plan struct {
	base    uint64
	image   ImageV2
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
	router neighbor.RouterID
	path   string
	hooks  Hooks
	mu     sync.Mutex
	active atomic.Pointer[Snapshot]
}

func Open(dir string, root neighbor.RouterID, hooks Hooks) (*Store, Receipt, error) {
	if !root.Valid() {
		return nil, Receipt{}, fmt.Errorf("invalid FIB router")
	}
	store := &Store{router: root, hooks: hooks}
	if dir == "" {
		return store, Receipt{}, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, Receipt{}, err
	}
	store.path = filepath.Join(dir, ImageNameV2)
	// Prefer the v2 group image. A legacy v1 file is still recovered when no v2
	// image has been published yet, and it stays on disk untouched.
	value, path, err := openPreferred(filepath.Join(dir, ImageNameV2), filepath.Join(dir, ImageName))
	if errors.Is(err, os.ErrNotExist) {
		return store, Receipt{}, nil
	}
	if err != nil {
		return nil, Receipt{}, err
	}
	if value.header().Router != root {
		return nil, Receipt{}, fmt.Errorf("FIB image %s is owned by %s, not %s", path, value.header().Router, root)
	}
	store.active.Store(value)
	return store, Receipt{Generation: value.Generation(), Source: value.Source(), Digest: value.Digest(),
		Summary: value.header().Install, Recovered: true}, nil
}

func openPreferred(primary, fallback string) (*Snapshot, string, error) {
	file, err := os.Open(primary)
	if err == nil {
		defer file.Close()
		snap, err := Restore(file)
		return snap, primary, err
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, primary, err
	}
	file, err = os.Open(fallback)
	if err != nil {
		return nil, fallback, err
	}
	defer file.Close()
	snap, err := Restore(file)
	return snap, fallback, err
}

// Restore reads either a v1 inline image or a v2 group-referenced image and
// returns the same canonical snapshot view.
func Restore(reader io.Reader) (*Snapshot, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, 64<<20+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > 64<<20 {
		return nil, fmt.Errorf("JSON exceeds %d bytes", 64<<20)
	}
	version, err := peekVersion(raw)
	if err != nil {
		return nil, err
	}
	switch version {
	case 1:
		var img ImageV1
		if err := neighbor.DecodeJSON(bytes.NewReader(raw), 64<<20, &img); err != nil {
			return nil, fmt.Errorf("read installed v1 FIB: %w", err)
		}
		return snapshot(img)
	case 2:
		var img ImageV2
		if err := neighbor.DecodeJSON(bytes.NewReader(raw), 64<<20, &img); err != nil {
			return nil, fmt.Errorf("read installed v2 FIB: %w", err)
		}
		return snapshotV2(img)
	default:
		return nil, fmt.Errorf("unsupported FIB image version %d", version)
	}
}

// peekVersion extracts the version field without accepting unknown fields or
// committing to a concrete image layout.
func peekVersion(raw []byte) (int, error) {
	var head struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return 0, fmt.Errorf("read installed FIB version: %w", err)
	}
	return head.Version, nil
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
	if old != nil && g.Revision().View < old.Source().View {
		return nil, ErrSuperseded
	}
	before := oldCandidates(old)
	desiredRows := desired.Candidates()
	var added, changed, removed int
	mergeRoutes(before, desiredRows, func(kind ChangeKind, _, _ *route.Candidate) {
		switch kind {
		case Added:
			added++
		case Removed:
			removed++
		case Changed:
			changed++
		}
	})
	summary := Summary{Added: added, Changed: changed, Removed: removed}
	sameRoutes := added+changed+removed == 0
	summary.NoChange = old != nil && sameRoutes && g.Revision() == old.Source()
	summary.MetadataOnly = old != nil && sameRoutes && !summary.NoChange
	generation := old.Generation()
	if !summary.NoChange {
		if generation == ^uint64(0) {
			return nil, fmt.Errorf("FIB generation exhausted")
		}
		generation++
	}
	next := &Plan{base: old.Generation(), summary: summary,
		image: buildImageV2(s.router, generation, g.Revision(), g.Watermarks(), summary, desiredRows)}
	if summary.NoChange {
		// Keep the installed identity byte-stable: a no-change plan is never
		// written, but its digest must match the snapshot it leaves in place.
		next.image.Digest = old.nativeDigest()
		return next, nil
	}
	digest, err := checkDigestV2(next.image)
	if err != nil {
		return nil, err
	}
	next.image.Digest = digest
	return next, nil
}

func oldCandidates(old *Snapshot) []route.Candidate {
	if old == nil {
		return nil
	}
	return old.candidates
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
	next, err := snapshotV2(p.image)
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
		// One atomic rename over a single file switches routes and the group
		// table together; reopening after a crash sees the complete old image or
		// the complete new image, never a partial pair.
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
