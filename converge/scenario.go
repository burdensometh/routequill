package converge

import (
	"context"
	"fmt"
	"time"

	"routequill/neighbor"
)

type LabStep struct {
	Name   string            `json:"name"`
	Router neighbor.RouterID `json:"router,omitempty"`
	Change *LocalChange      `json:"change,omitempty"`
	Verify *LabCase          `json:"verify,omitempty"`
	Await  bool              `json:"await,omitempty"`
}

type LabScenario struct {
	Version int       `json:"version"`
	Steps   []LabStep `json:"steps"`
}

type LabStepResult struct {
	Name         string         `json:"name"`
	Receipt      *ActionReceipt `json:"receipt,omitempty"`
	Settled      *LabStatus     `json:"settled,omitempty"`
	Verification *LabResult     `json:"verification,omitempty"`
	Error        string         `json:"error,omitempty"`
}

type LabRun struct {
	Complete bool            `json:"complete"`
	Steps    []LabStepResult `json:"steps"`
}

// RunScenario uses the same public local controls as direct operator calls.
// Validate all steps before committing the first change.
func (l *Lab) RunScenario(ctx context.Context, scenario LabScenario, poll time.Duration, rounds int) (LabRun, error) {
	if err := l.validateScenario(scenario); err != nil {
		return LabRun{}, err
	}
	run := LabRun{Steps: make([]LabStepResult, 0, len(scenario.Steps))}
	for _, step := range scenario.Steps {
		result, err := l.runStep(ctx, step, poll, rounds)
		if err != nil {
			result.Error = err.Error()
		}
		run.Steps = append(run.Steps, result)
		if err != nil {
			return run, fmt.Errorf("step %s: %w", result.Name, err)
		}
	}
	run.Complete = true
	return run, nil
}

func (l *Lab) runStep(ctx context.Context, step LabStep, poll time.Duration, rounds int) (LabStepResult, error) {
	out := LabStepResult{Name: step.Name}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if step.Change != nil {
		var receipt ActionReceipt
		if err := l.clients[step.Router].Post(ctx, "/v1/change", step.Change, &receipt); err != nil {
			return out, err
		}
		out.Receipt = &receipt
		sessionOnly := step.Change.Action == "pause" || step.Change.Action == "resume"
		if receipt.Changed && !receipt.Advertised && !sessionOnly {
			return out, fmt.Errorf("local change saved but advertisement is pending: %s", receipt.Warning)
		}
		if step.Await && receipt.Changed && !sessionOnly {
			if err := l.awaitApply(ctx, step.Router, receipt.Revision.View, poll); err != nil {
				return out, err
			}
		}
	}
	if step.Await {
		result, err := l.Await(ctx, poll, rounds)
		out.Settled = &result
		if err != nil {
			return out, err
		}
	}
	if step.Verify != nil {
		report, err := l.Check(ctx, *step.Verify)
		out.Verification = &report
		if err != nil {
			return out, err
		}
		if !report.Passed {
			return out, fmt.Errorf("unexpected forwarding result")
		}
	}
	return out, nil
}

func (l *Lab) awaitApply(ctx context.Context, id neighbor.RouterID, view uint64, poll time.Duration) error {
	if poll < 10*time.Millisecond {
		return fmt.Errorf("invalid polling interval")
	}
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		var s Status
		if err := l.clients[id].Get(ctx, "/v1/status", &s); err != nil {
			return err
		}
		if s.Installed.Source.View >= view {
			return nil
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *Lab) validateScenario(plan LabScenario) error {
	if plan.Version != 1 || len(plan.Steps) == 0 || len(plan.Steps) > 64 {
		return fmt.Errorf("invalid v1 scenario size or version")
	}
	names := make(map[string]bool)
	for _, step := range plan.Steps {
		if step.Name == "" || len(step.Name) > 80 || names[step.Name] ||
			(step.Change == nil && step.Verify == nil && !step.Await) {
			return fmt.Errorf("invalid or repeated scenario step %q", step.Name)
		}
		names[step.Name] = true
		if step.Change != nil {
			if _, known := l.clients[step.Router]; !known {
				return fmt.Errorf("step %s has unknown router", step.Name)
			}
			if err := l.validateChange(step.Router, *step.Change); err != nil {
				return fmt.Errorf("step %s: %w", step.Name, err)
			}
		} else if step.Router != "" {
			return fmt.Errorf("step %s specifies a router without a change", step.Name)
		}
		if step.Verify != nil {
			if err := l.validateCase(*step.Verify); err != nil {
				return fmt.Errorf("step %s: %w", step.Name, err)
			}
		}
	}
	return nil
}

func (l *Lab) validateChange(id neighbor.RouterID, change LocalChange) error {
	switch change.Action {
	case "up", "down", "cost", "pause", "resume":
		peers := l.adjacent[id]
		if _, ok := peers[change.Peer]; !ok {
			return fmt.Errorf("router %s has no adjacency to %s", id, change.Peer)
		}
		if change.Action == "cost" && change.Cost == 0 {
			return fmt.Errorf("link cost must be positive")
		}
		return nil
	case "announce", "withdraw":
		return (neighbor.Prefix{Network: change.Network, Cost: change.Cost}).Validate()
	default:
		return fmt.Errorf("unknown local action %q", change.Action)
	}
}
