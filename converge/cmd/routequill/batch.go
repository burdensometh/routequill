package main

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"routequill/converge"
	"routequill/neighbor"
)

const batchUsage = `batch apply FILE -state DIR        confirm one v2 batch on stopped state
batch journal -state DIR           list confirmed batch identities
batch audit -state DIR FROM THROUGH
batch mark -state DIR BATCH        test one identity
`

// batch exposes the v2 batch journal at the operator boundary. Each command
// works on a stopped node's state directory and claims the same lock a running
// node holds, so batch submission never races a live router.
func batch(args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("batch requires apply|journal|audit|mark\n%s", batchUsage)
	}
	switch args[0] {
	case "apply":
		return batchApply(args[1:], out)
	case "journal":
		return batchJournal(args[1:], out)
	case "audit":
		return batchAudit(args[1:], out)
	case "mark":
		return batchMark(args[1:], out)
	default:
		return fmt.Errorf("unknown batch operation %q\n%s", args[0], batchUsage)
	}
}

func batchApply(args []string, out io.Writer) error {
	state, rest, err := stateFlags(args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return fmt.Errorf("batch apply requires exactly one document")
	}
	f, err := os.Open(rest[0])
	if err != nil {
		return err
	}
	defer f.Close()
	var doc converge.BatchDocument
	if err := neighbor.DecodeJSON(f, 16<<20, &doc); err != nil {
		return fmt.Errorf("read batch document: %w", err)
	}
	rec, err := converge.SubmitBatch(state, doc)
	if err != nil {
		return err
	}
	return emit(out, rec)
}

func batchJournal(args []string, out io.Writer) error {
	state, rest, err := stateFlags(args)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return fmt.Errorf("batch journal takes no positional arguments")
	}
	report, err := converge.ConfirmedBatches(state)
	if err != nil {
		return err
	}
	return emit(out, report)
}

func batchAudit(args []string, out io.Writer) error {
	state, rest, err := stateFlags(args)
	if err != nil {
		return err
	}
	if len(rest) != 2 {
		return fmt.Errorf("batch audit requires FROM and THROUGH")
	}
	from, err := strconv.ParseUint(rest[0], 10, 64)
	if err != nil {
		return err
	}
	through, err := strconv.ParseUint(rest[1], 10, 64)
	if err != nil {
		return err
	}
	report, err := converge.BatchAudit(state, from, through)
	if err != nil {
		return err
	}
	return emit(out, report)
}

func batchMark(args []string, out io.Writer) error {
	state, rest, err := stateFlags(args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return fmt.Errorf("batch mark requires one batch identity")
	}
	digest, ok, err := converge.BatchMark(state, rest[0])
	if err != nil {
		return err
	}
	return emit(out, struct {
		Batch     string `json:"batch_id"`
		Digest    string `json:"sha256,omitempty"`
		Confirmed bool   `json:"confirmed"`
	}{rest[0], digest, ok})
}

// stateFlags extracts "-state DIR" from any position and returns the remaining
// positional operands.
func stateFlags(args []string) (string, []string, error) {
	state := ""
	var rest []string
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "-state":
			if i+1 >= len(args) {
				return "", nil, fmt.Errorf("-state requires a directory")
			}
			i++
			state = args[i]
		case len(args[i]) > len("-state=") && args[i][:len("-state=")] == "-state=":
			state = args[i][len("-state="):]
		default:
			rest = append(rest, args[i])
		}
	}
	if state == "" {
		return "", nil, fmt.Errorf("-state DIR is required")
	}
	return state, rest, nil
}
