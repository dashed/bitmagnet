//go:build integration

// Package spockdrive lets `spock test` drive Go code: it names one step of a model per line on
// stdin, and compares the state on each reply with the model.
package spockdrive

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
)

// The requests, besides "quit", that Serve leaves to its caller.
const (
	Reset = "reset"
	Step  = "step"
)

type Request struct {
	Op     string            `json:"op"`
	Action string            `json:"action"`
	Args   []json.RawMessage `json:"args"`
}

// ErrRefused, with a state, says that the code turned the step down. It fails the test if the model
// allows the step.
var ErrRefused = errors.New("refused")

// Serve answers spock's requests, one JSON line each, until it quits.
func Serve(t *testing.T, answer func(Request) (map[string]any, error)) {
	t.Helper()

	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)

	for in.Scan() {
		var request Request
		if err := json.Unmarshal(in.Bytes(), &request); err != nil {
			t.Fatalf("request %q: %v", in.Text(), err)
		}

		if request.Op == "quit" {
			return
		}

		reply := map[string]any{}

		state, err := answer(request)

		switch {
		case errors.Is(err, ErrRefused):
			reply["outcome"], reply["state"] = "refused", state
		case err != nil:
			reply["error"] = err.Error()
		default:
			reply["state"] = state
		}

		if err := out.Encode(reply); err != nil {
			t.Fatalf("reply: %v", err)
		}
	}

	if err := in.Err(); err != nil {
		t.Fatalf("read requests: %v", err)
	}
}

// Args reads a step's arguments.
func Args(args []json.RawMessage, into ...any) error {
	if len(args) != len(into) {
		return fmt.Errorf("got %d arguments, want %d", len(args), len(into))
	}

	for i, arg := range args {
		if err := json.Unmarshal(arg, into[i]); err != nil {
			return fmt.Errorf("argument %d: %w", i, err)
		}
	}

	return nil
}
