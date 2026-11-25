package converge

import (
	"os"
	"path/filepath"
	"testing"

	"routequill/lsdb"
)

func TestCapturedV1StateIsIndependentlyReadable(t *testing.T) {
	path := filepath.Join("..", "examples", "state-v1")
	report, err := InspectState(path)
	if err != nil {
		t.Fatal(err)
	}
	if report.Router != "A" || report.LocalIncarnation != 2 || report.Installed.Generation < 2 ||
		report.Journal.Checkpoint.Index < 4 || report.Journal.Unconfirmed != 0 {
		t.Fatalf("unexpected confirmed sample: %+v", report)
	}
	file, err := os.Open(filepath.Join(path, lsdb.JournalName))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	db, cp, err := lsdb.ReplayV1(file)
	if err != nil || cp.Revision != report.Journal.Checkpoint.Revision {
		t.Fatalf("standalone replay: %+v %v", cp, err)
	}
	for _, p := range db.Snapshot().Prefixes() {
		if p.Network.String() == "198.51.100.0/24" {
			t.Fatal("withdrawn prefix survived persisted replay")
		}
	}
}
