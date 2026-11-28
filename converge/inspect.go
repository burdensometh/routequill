package converge

import (
	"fmt"
	"os"
	"path/filepath"

	"routequill/fib"
	"routequill/lsdb"
	"routequill/neighbor"
)

type StateReport struct {
	Router           neighbor.RouterID      `json:"router"`
	LocalIncarnation uint64                 `json:"local_incarnation"`
	Installed        fib.Receipt            `json:"installed"`
	InstalledRoutes  int                    `json:"installed_routes"`
	AtConfirmedHead  bool                   `json:"at_confirmed_head"`
	Journal          lsdb.JournalInspection `json:"journal"`
}

func InspectState(dir string) (StateReport, error) {
	local, err := os.Open(filepath.Join(dir, localFile))
	if err != nil {
		return StateReport{}, err
	}
	defer local.Close()
	var own LocalState
	if err := neighbor.DecodeJSON(local, 16<<20, &own); err != nil {
		return StateReport{}, err
	}
	if own.Version != 1 || !own.Router.Valid() || own.Incarnation == 0 {
		return StateReport{}, fmt.Errorf("invalid local state identity")
	}
	image, imagePath, err := openInstalledImage(dir)
	if err != nil {
		return StateReport{}, err
	}
	defer image.Close()
	table, err := fib.Restore(image)
	if err != nil {
		return StateReport{}, err
	}
	header := table.Image()
	if header.Router != own.Router {
		return StateReport{}, fmt.Errorf("local state belongs to %s but FIB %s belongs to %s", own.Router, imagePath, header.Router)
	}
	journal, err := lsdb.Inspect(dir, table.Source().View)
	if err != nil {
		return StateReport{}, err
	}
	if journal.RequestedRevision == nil || *journal.RequestedRevision != table.Source() {
		return StateReport{}, fmt.Errorf("installed source revision is not in confirmed journal")
	}
	for _, w := range journal.Checkpoint.HighWater {
		if w.Origin == own.Router && w.Version.Incarnation > own.Incarnation {
			return StateReport{}, fmt.Errorf("local incarnation is behind its confirmed watermark")
		}
	}
	rec := fib.Receipt{Generation: table.Generation(), Source: table.Source(), Digest: table.Digest(), Summary: header.Install}
	return StateReport{Router: own.Router, LocalIncarnation: own.Incarnation, Installed: rec,
		InstalledRoutes: table.Count(), AtConfirmedHead: table.Source() == journal.Checkpoint.Revision, Journal: journal}, nil
}

// openInstalledImage opens the current forwarding image, preferring the v2
// group table and falling back to the legacy inline v1 image for old state
// directories that have not published a v2 image yet.
func openInstalledImage(dir string) (*os.File, string, error) {
	for _, name := range []string{fib.ImageNameV2, fib.ImageName} {
		path := filepath.Join(dir, name)
		f, err := os.Open(path)
		if err == nil {
			return f, path, nil
		}
		if !os.IsNotExist(err) {
			return nil, path, err
		}
	}
	return nil, filepath.Join(dir, fib.ImageNameV2), os.ErrNotExist
}
