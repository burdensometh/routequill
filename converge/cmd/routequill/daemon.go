package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"routequill/converge"
	"routequill/neighbor"
)

func startup(ctx context.Context, command string, args []string, out, errout io.Writer) error {
	f := flags(command, errout)
	config := f.String("config", "", "local topology v1 file")
	router := f.String("router", "", "router ID")
	fabric := f.String("fabric", "", "private fabric directory")
	state := f.String("state", "", "router state directory")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *config == "" {
		return fmt.Errorf("expected -config FILE")
	}
	cfg, err := neighbor.Load(*config)
	if err != nil {
		return err
	}
	if command == "check" {
		return emit(out, cfg)
	}
	if !neighbor.RouterID(*router).Valid() || *fabric == "" || *state == "" {
		return fmt.Errorf("router, fabric and state are required")
	}
	ctx, end := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer end()
	node, err := converge.Open(converge.Options{Config: cfg, Router: neighbor.RouterID(*router),
		FabricDir: *fabric, StateDir: *state})
	if err != nil {
		return err
	}
	defer node.Close()
	local := converge.Control{Node: node}
	listener, err := local.Listen()
	if err != nil {
		return err
	}
	defer listener.Close()
	server := local.Server()
	defer server.Close()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runDone := make(chan error, 1)
	httpDone := make(chan error, 1)
	go func() { runDone <- node.Run(runCtx) }()
	go func() { httpDone <- server.Serve(listener) }()
	fmt.Fprintf(errout, "router %s listening at %s\n", *router, node.ControlPath())
	select {
	case err := <-runDone:
		return err
	case err := <-httpDone:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		cancel()
		shutdown, finish := context.WithTimeout(context.Background(), 2*time.Second)
		defer finish()
		server.Shutdown(shutdown)
		return <-runDone
	}
}
