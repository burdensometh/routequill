package main

import (
	"context"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"strconv"

	"routequill/converge"
	"routequill/fib"
	"routequill/neighbor"
	"routequill/probe"
)

func control(ctx context.Context, args []string, out, errout io.Writer) error {
	f := flags("ctl", errout)
	fabric := f.String("fabric", "", "fabric directory")
	router := f.String("router", "", "target router")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() == 0 {
		return fmt.Errorf("control operation is required")
	}
	socket, err := converge.ControlSocket(*fabric, neighbor.RouterID(*router))
	if err != nil {
		return err
	}
	call := converge.NewClient(socket)
	value, err := perform(ctx, call, f.Arg(0), f.Args()[1:])
	if err != nil {
		return err
	}
	return emit(out, value)
}

func perform(ctx context.Context, call converge.Client, action string, args []string) (any, error) {
	switch action {
	case "status", "fib", "graph", "origins":
		if len(args) != 0 {
			return nil, fmt.Errorf("%s requires no operands", action)
		}
		return read(ctx, call, "/v1/"+action)
	case "path", "prefix":
		if len(args) != 1 {
			return nil, fmt.Errorf("%s requires one operand", action)
		}
		key := "router"
		if action == "prefix" {
			key = "network"
		}
		return read(ctx, call, "/v1/"+action+"?"+key+"="+url.QueryEscape(args[0]))
	case "link", "announce", "withdraw":
		change, err := mutation(action, args)
		if err != nil {
			return nil, err
		}
		var value converge.ActionReceipt
		err = call.Post(ctx, "/v1/change", change, &value)
		return value, err
	case "probe":
		in, err := probeArgs(args)
		if err != nil {
			return nil, err
		}
		var trace probe.Trace
		err = call.Post(ctx, "/v1/probe", in, &trace)
		return trace, err
	case "lookup":
		if len(args) > 2 {
			return nil, fmt.Errorf("lookup requires DEST [SPORT]")
		}
		in, err := probeArgs(args)
		if err != nil {
			return nil, err
		}
		var decision fib.Decision
		err = call.Post(ctx, "/v1/lookup", in.Flow, &decision)
		return decision, err
	case "verify":
		req, err := verifyFile(args)
		if err != nil {
			return nil, err
		}
		var result probe.CheckResult
		err = call.Post(ctx, "/v1/verify", req, &result)
		return result, err
	default:
		return nil, fmt.Errorf("unknown control action %q", action)
	}
}

func read(ctx context.Context, call converge.Client, path string) (any, error) {
	var box any
	err := call.Get(ctx, path, &box)
	return box, err
}

func mutation(action string, args []string) (converge.LocalChange, error) {
	c := converge.LocalChange{Action: action}
	if action == "link" {
		// link PEER up|down [LINK]  or  link PEER cost METRIC [LINK]
		if len(args) < 2 || len(args) > 4 {
			return c, fmt.Errorf("link requires peer and action")
		}
		c.Peer, c.Action = neighbor.RouterID(args[0]), args[1]
		switch {
		case len(args) == 2 && (c.Action == "up" || c.Action == "down"):
			return c, nil
		case len(args) == 3 && (c.Action == "up" || c.Action == "down"):
			c.Link = neighbor.LinkID(args[2])
			return c, nil
		case len(args) == 3 && c.Action == "cost":
			metric, err := strconv.ParseUint(args[2], 10, 32)
			c.Cost = uint32(metric)
			return c, err
		case len(args) == 4 && c.Action == "cost":
			metric, err := strconv.ParseUint(args[2], 10, 32)
			c.Cost, c.Link = uint32(metric), neighbor.LinkID(args[3])
			return c, err
		default:
			return c, fmt.Errorf("link expects up|down [LINK] or cost METRIC [LINK]")
		}
	}
	if (action == "announce" && len(args) != 2) || (action == "withdraw" && len(args) != 1) {
		return c, fmt.Errorf("expected announce NETWORK METRIC or withdraw NETWORK")
	}
	p, err := neighbor.ParseNetwork(args[0])
	if err != nil {
		return c, err
	}
	c.Network = p
	if action == "announce" {
		metric, err := strconv.ParseUint(args[1], 10, 32)
		c.Cost = uint32(metric)
		return c, err
	}
	return c, nil
}

func probeArgs(args []string) (converge.ProbeInput, error) {
	if len(args) == 0 || len(args) > 3 {
		return converge.ProbeInput{}, fmt.Errorf("probe requires DEST [SPORT [HOPS]]")
	}
	dst, err := neighbor.ParseAddress(args[0])
	if err != nil {
		return converge.ProbeInput{}, err
	}
	source := netip.MustParseAddr("192.0.2.10")
	if dst.Is6() {
		source = netip.MustParseAddr("2001:db8::10")
	}
	in := converge.ProbeInput{Flow: fib.Flow{Source: source, Destination: dst, SourcePort: 12000,
		DestPort: 33434, Protocol: 17}, Limit: 16, Payload: []byte("routequill-probe-v1")}
	if len(args) >= 2 {
		port, err := strconv.ParseUint(args[1], 10, 16)
		if err != nil {
			return in, err
		}
		in.Flow.SourcePort = uint16(port)
	}
	if len(args) == 3 {
		limit, err := strconv.ParseUint(args[2], 10, 8)
		if err != nil {
			return in, err
		}
		in.Limit = int(limit)
	}
	return in, nil
}

func verifyFile(args []string) (probe.CheckRequest, error) {
	var req probe.CheckRequest
	if len(args) != 1 {
		return req, fmt.Errorf("verify requires a JSON file")
	}
	f, err := os.Open(args[0])
	if err != nil {
		return req, err
	}
	defer f.Close()
	err = neighbor.DecodeJSON(f, 256<<10, &req)
	return req, err
}
