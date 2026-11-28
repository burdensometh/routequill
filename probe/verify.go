package probe

import (
	"context"
	"fmt"
	"slices"

	"routequill/fib"
	"routequill/neighbor"
)

const maxCheckFlows = 128

type FlowResult struct {
	Trace    Trace  `json:"trace"`
	Expected bool   `json:"expected_result"`
	Error    string `json:"error,omitempty"`
}

type CheckResult struct {
	Generation uint64              `json:"generation"`
	Current    uint64              `json:"current_generation"`
	Covered    []neighbor.RouterID `json:"covered_first_hops"`
	Passed     bool                `json:"passed"`
	Comparable bool                `json:"comparable"`
	Flows      []FlowResult        `json:"flows"`
}

type CheckRequest struct {
	Flows  []fib.Flow `json:"flows"`
	Expect Outcome    `json:"expect"`
	Limit  int        `json:"limit"`
}

func (e *Engine) Check(ctx context.Context, request CheckRequest) (CheckResult, error) {
	if len(request.Flows) == 0 || len(request.Flows) > maxCheckFlows {
		return CheckResult{}, fmt.Errorf("verification requires 1–%d flows", maxCheckFlows)
	}
	switch request.Expect {
	case Delivered, NoRoute, LinkDown, HopsExceeded, NoEndpoint, Terminated:
	default:
		return CheckResult{}, fmt.Errorf("unknown expected outcome")
	}
	if request.Limit < 1 || request.Limit > MaxHops {
		return CheckResult{}, fmt.Errorf("invalid verification hop limit")
	}
	start := e.fib.Snapshot().Generation()
	result := CheckResult{Generation: start, Passed: true, Comparable: true, Covered: []neighbor.RouterID{}}
	for _, f := range request.Flows {
		if err := ctx.Err(); err != nil {
			return CheckResult{}, err
		}
		trace, err := e.Send(ctx, f, request.Limit, []byte("routequill-verify"))
		row := FlowResult{Trace: trace, Expected: err == nil && trace.Result == request.Expect}
		if err != nil {
			row.Error = err.Error()
		}
		if !row.Expected {
			result.Passed = false
		}
		if len(trace.Hops) > 0 {
			first := trace.Hops[0].Decision
			if first.Generation != start {
				result.Comparable = false
			}
			if first.NextHop != "" {
				result.Covered = append(result.Covered, first.NextHop)
			}
		}
		result.Flows = append(result.Flows, row)
	}
	result.Current = e.fib.Snapshot().Generation()
	if result.Current != start {
		result.Comparable = false
	}
	result.Passed = result.Passed && result.Comparable
	slices.Sort(result.Covered)
	result.Covered = slices.Compact(result.Covered)
	return result, nil
}
