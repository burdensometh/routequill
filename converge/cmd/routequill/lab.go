package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"routequill/converge"
	"routequill/neighbor"
)

func labCommand(ctx context.Context, args []string, out, errout io.Writer) error {
	f := flags("lab", errout)
	conf := f.String("config", "", "topology v1 file")
	fabric := f.String("fabric", "", "fabric directory")
	timeout := f.Duration("timeout", 8*time.Second, "total observation timeout")
	poll := f.Duration("poll", 100*time.Millisecond, "status sampling interval")
	rounds := f.Int("rounds", 2, "required consecutive stable observations")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *conf == "" || *fabric == "" || *timeout <= 0 || *timeout > time.Minute || f.NArg() == 0 {
		return fmt.Errorf("expected lab -config FILE -fabric DIR snapshot|await|verify|run")
	}
	cfg, err := neighbor.Load(*conf)
	if err != nil {
		return err
	}
	lab, err := converge.NewLab(cfg, *fabric)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	switch f.Arg(0) {
	case "snapshot":
		if f.NArg() == 1 {
			return emit(out, lab.Snapshot(ctx))
		}
	case "await":
		if f.NArg() == 1 {
			status, err := lab.Await(ctx, *poll, *rounds)
			return errors.Join(emit(out, status), err)
		}
	case "verify":
		if f.NArg() == 2 {
			file, err := os.Open(f.Arg(1))
			if err != nil {
				return err
			}
			defer file.Close()
			var testcase converge.LabCase
			if err := neighbor.DecodeJSON(file, 256<<10, &testcase); err != nil {
				return err
			}
			report, err := lab.Check(ctx, testcase)
			if err == nil && !report.Passed {
				err = fmt.Errorf("one or more actual forwarding observations differed")
			}
			return errors.Join(emit(out, report), err)
		}
	case "run":
		if f.NArg() == 2 {
			file, err := os.Open(f.Arg(1))
			if err != nil {
				return err
			}
			defer file.Close()
			var testcase converge.LabScenario
			if err := neighbor.DecodeJSON(file, 512<<10, &testcase); err != nil {
				return err
			}
			report, err := lab.RunScenario(ctx, testcase, *poll, *rounds)
			return errors.Join(emit(out, report), err)
		}
	}
	return fmt.Errorf("invalid lab command or operands")
}
