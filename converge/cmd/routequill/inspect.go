package main

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"routequill/converge"
	"routequill/fib"
	"routequill/lsdb"
)

func inspect(args []string, out io.Writer) error {
	if len(args) == 2 && args[0] == "state" {
		report, err := converge.InspectState(args[1])
		if err != nil {
			return err
		}
		return emit(out, report)
	}
	if len(args) > 0 && args[0] == "compare" {
		return compareFiles(args[1:], out)
	}
	if len(args) > 0 && args[0] == "timeline" {
		return timeline(args[1:], out)
	}
	if len(args) != 2 {
		return fmt.Errorf("inspect requires fib|fibv2|journal FILE")
	}
	f, err := os.Open(args[1])
	if err != nil {
		return err
	}
	defer f.Close()
	switch args[0] {
	case "fib":
		im, err := fib.Restore(f)
		if err != nil {
			return err
		}
		// The logical candidate view stays version-agnostic: shared groups are
		// expanded inline so existing v1 consumers keep their exact shape.
		return emit(out, im.Image())
	case "fibv2":
		im, err := fib.Restore(f)
		if err != nil {
			return err
		}
		return emit(out, im.ImageV2())
	case "journal":
		_, cp, err := lsdb.ReplayV1(f)
		if err != nil {
			return err
		}
		return emit(out, cp)
	default:
		return fmt.Errorf("inspect requires fib, fibv2 or journal")
	}
}

func compareFiles(args []string, out io.Writer) error {
	if len(args) < 2 || len(args) > 3 {
		return fmt.Errorf("compare requires OLD NEW [LIMIT]")
	}
	limit := 64
	if len(args) == 3 {
		value, err := strconv.Atoi(args[2])
		if err != nil {
			return err
		}
		limit = value
	}
	load := func(path string) (*fib.Snapshot, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return fib.Restore(f)
	}
	before, err := load(args[0])
	if err != nil {
		return err
	}
	after, err := load(args[1])
	if err != nil {
		return err
	}
	report, err := fib.Compare(before, after, limit)
	if err != nil {
		return err
	}
	return emit(out, report)
}

func timeline(args []string, out io.Writer) error {
	if len(args) != 3 {
		return fmt.Errorf("timeline requires JOURNAL FROM THROUGH")
	}
	start, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil {
		return err
	}
	end, err := strconv.ParseUint(args[2], 10, 64)
	if err != nil {
		return err
	}
	f, err := os.Open(args[0])
	if err != nil {
		return err
	}
	defer f.Close()
	report, err := lsdb.Audit(f, start, end)
	if err != nil {
		return err
	}
	return emit(out, report)
}
