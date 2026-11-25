package converge

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"routequill/neighbor"
)

func claim(dir, name string) (*os.File, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock %s in %s: %w", name, dir, err)
	}
	return f, nil
}

func fabricLock(dir string, id neighbor.RouterID) (*os.File, error) {
	return claim(dir, string(id)+".lock")
}
