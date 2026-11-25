package lsdb

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type ReplaceHook func() error

// ReplaceFile reports true once rename made the new state visible. A later
// directory sync error means that the publication is visible, but uncertain
// after a machine crash.
func ReplaceFile(path string, beforeRename ReplaceHook, write func(io.Writer) error) (bool, error) {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".routequill-")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name())
	if err := write(f); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return false, err
	}
	if err := f.Close(); err != nil {
		return false, err
	}
	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			return false, err
		}
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return false, err
	}
	d, err := os.Open(dir)
	if err != nil {
		return true, err
	}
	defer d.Close()
	return true, d.Sync()
}

func ReplaceJSON(path string, beforeRename ReplaceHook, v any) (bool, error) {
	return ReplaceFile(path, beforeRename, func(w io.Writer) error {
		return json.NewEncoder(w).Encode(v)
	})
}

func WriteAll(dst io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := dst.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) {
			return fmt.Errorf("partial write: %w", io.ErrShortWrite)
		}
		b = b[n:]
	}
	return nil
}
