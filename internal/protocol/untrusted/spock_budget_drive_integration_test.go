//go:build integration

package untrusted

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
)

// The constants of the model `budget`.
const (
	driveTime = 2
	driveRead = "Reads"
	driveWait = "Waits"
	driveFull = "Whole"
	driveFail = "Failed"
	driveNone = "NoRoom"
)

var driveLimits = limits{all: 5, growing: 4, share: 3, small: 2}

var driveNames = []string{"a", "b", "c", "d"}

// driveOne is a request with its share. What has come and how long it takes is the driver's, the rest is asked
// from the share.
type driveOne struct {
	share  *Share
	phase  string
	pieces int
	age    int
}

func (o *driveOne) isOpen() bool { return o.phase == driveRead || o.phase == driveWait }

func (o *driveOne) end(phase string) {
	o.share.Release()
	*o = driveOne{share: o.share, phase: phase}
}

type budgetDrive struct {
	budget   *Budget
	requests map[string]*driveOne
	mistake  string
}

// TestSpockDriveMemoryBudget isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-memory-budget.sh and names the steps of dht_memory_budget.spock.
//
//nolint:paralleltest // It talks to spock on stdin and stdout.
func TestSpockDriveMemoryBudget(t *testing.T) {
	mistake := os.Getenv("SPOCK_DRIVE_MEMORY_BUDGET")
	if mistake == "" {
		t.Skip("SPOCK_DRIVE_MEMORY_BUDGET not set, run by spock test")
	}

	limits := driveLimits

	switch mistake {
	case "right", "refuses-everything", "keeps-the-room-of-a-failed-one", "goes-on-without-room":
	case "large-ones-may-take-all":
		limits.growing = limits.all
	case "one-may-take-all":
		limits.share = limits.all
	case "nobody-is-small":
		limits.small = 0
	default:
		t.Fatalf("unknown mistake %q", mistake)
	}

	var drive *budgetDrive

	spockdrive.Serve(t, func(request spockdrive.Request) (map[string]any, error) {
		switch request.Op {
		case spockdrive.Reset:
			drive = &budgetDrive{
				budget:   newBudget(limits),
				requests: map[string]*driveOne{},
				mistake:  mistake,
			}
			for _, name := range driveNames {
				drive.requests[name] = &driveOne{phase: "Idle"}
			}

			return drive.state()
		case spockdrive.Step:
			if mistake == "refuses-everything" {
				state, err := drive.state()
				return state, errors.Join(err, spockdrive.ErrRefused)
			}

			return drive.step(request)
		default:
			return nil, fmt.Errorf("unknown request %q", request.Op)
		}
	})
}

func (d *budgetDrive) state() (map[string]any, error) {
	requests, room := make([][2]any, 0, len(driveNames)), 0

	for _, name := range driveNames {
		one := d.requests[name]
		held := 0

		if one.share != nil {
			held = one.share.held
		}

		room += held
		requests = append(requests, [2]any{name, map[string]any{
			"phase": one.phase, "pieces": one.pieces, "room": held, "age": one.age,
		}})
	}

	if held := d.budget.Held(); held != room {
		return nil, fmt.Errorf("the shares have %d, and the budget %d", room, held)
	}

	return map[string]any{"requests": requests}, nil
}

func (d *budgetDrive) step(request spockdrive.Request) (map[string]any, error) {
	var (
		action = strings.TrimPrefix(request.Action, "State::")
		done   bool
	)

	if action == "time_passes" {
		done = d.timePasses()
	} else {
		var name string
		if err := spockdrive.Args(request.Args, &name); err != nil {
			return nil, err
		}

		one, ok := d.requests[name]
		if !ok {
			return nil, fmt.Errorf("unknown request %q", name)
		}

		var err error
		if done, err = d.stepOf(one, action); err != nil {
			return nil, err
		}
	}

	state, err := d.state()
	if err == nil && !done {
		err = spockdrive.ErrRefused
	}

	return state, err
}

func (d *budgetDrive) timePasses() bool {
	for _, one := range d.requests {
		if one.isOpen() && one.age >= driveTime {
			return false
		}
	}

	for _, one := range d.requests {
		if one.isOpen() {
			one.age++
		}
	}

	return true
}

// stepOf does what the requester and the crawler do with the share of a request, and returns whether they can.
func (d *budgetDrive) stepOf(one *driveOne, action string) (bool, error) {
	switch action {
	case "asks":
		if one.isOpen() || one.phase == driveFull {
			return false, nil
		}

		*one = driveOne{share: d.budget.Share(), phase: driveRead}
	case "piece_comes":
		if one.phase != driveRead {
			return false, nil
		}

		return true, d.takePiece(one)
	case "gets_room":
		if one.phase != driveWait {
			return false, nil
		}

		if err := d.takePiece(one); err != nil {
			return false, err
		}

		return one.phase == driveRead, nil
	case "is_whole":
		if one.phase != driveRead || one.pieces == 0 {
			return false, nil
		}

		one.phase, one.age = driveFull, 0
	case "fails":
		if one.phase != driveRead {
			return false, nil
		}

		if d.mistake == "keeps-the-room-of-a-failed-one" {
			*one = driveOne{share: one.share, phase: driveFail}
		} else {
			one.end(driveFail)
		}
	case "time_is_up":
		if !one.isOpen() || one.age < driveTime {
			return false, nil
		}

		if one.phase == driveWait {
			// As Resize does.
			one.share.stopWaiting()
			one.end(driveNone)
		} else {
			one.end(driveFail)
		}
	case "is_saved":
		if one.phase != driveFull {
			return false, nil
		}

		one.end("Saved")
	default:
		return false, fmt.Errorf("unknown action %q", action)
	}

	return true, nil
}

func (d *budgetDrive) takePiece(one *driveOne) error {
	freed, err := one.share.take(one.pieces + 1)

	switch {
	case errors.Is(err, ErrNeverFits):
		one.end(driveFail)
	case errors.Is(err, ErrNoRoom):
		one.end(driveNone)
	case err != nil:
		return err
	case freed != nil && d.mistake != "goes-on-without-room":
		one.phase = driveWait
	default:
		one.pieces++
		one.phase = driveRead
	}

	return nil
}
