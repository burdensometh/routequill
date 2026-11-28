package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
)

const usage = `RouteQuill local link-state router

  routequill serve -config FILE -router ID -fabric DIR -state DIR
  routequill check -config FILE
  routequill ctl -fabric DIR -router ID status|fib|graph|origins
  routequill ctl -fabric DIR -router ID path ROUTER
  routequill ctl -fabric DIR -router ID prefix NETWORK
  routequill ctl -fabric DIR -router ID link PEER up|down
  routequill ctl -fabric DIR -router ID link PEER cost METRIC
  routequill ctl -fabric DIR -router ID announce NETWORK METRIC
  routequill ctl -fabric DIR -router ID withdraw NETWORK
  routequill ctl -fabric DIR -router ID terminate NETWORK
  routequill ctl -fabric DIR -router ID unterminate NETWORK
  routequill ctl -fabric DIR -router ID probe DEST [SPORT [HOPS]]
  routequill ctl -fabric DIR -router ID lookup DEST [SPORT]
  routequill ctl -fabric DIR -router ID verify FILE
  routequill inspect fib|journal FILE
  routequill inspect state DIR
  routequill inspect compare OLD NEW [LIMIT]
  routequill inspect timeline JOURNAL FROM THROUGH
  routequill lab -config FILE -fabric DIR snapshot|await
  routequill lab -config FILE -fabric DIR verify CASE
  routequill lab -config FILE -fabric DIR run SCENARIO
`

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errout io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		_, err := fmt.Fprint(out, usage)
		return err
	}
	switch args[0] {
	case "serve", "check":
		return startup(ctx, args[0], args[1:], out, errout)
	case "ctl":
		return control(ctx, args[1:], out, errout)
	case "inspect":
		return inspect(args[1:], out)
	case "lab":
		return labCommand(ctx, args[1:], out, errout)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func flags(name string, errout io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(errout)
	return f
}

func emit(out io.Writer, result any) error {
	e := json.NewEncoder(out)
	e.SetIndent("", "  ")
	return e.Encode(result)
}
