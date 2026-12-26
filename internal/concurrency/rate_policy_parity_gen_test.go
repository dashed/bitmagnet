package concurrency

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

var updateDHTRatePolicyParity = flag.Bool(
	"update-dht-rate-policy-parity",
	false,
	"rewrite the Rust DHT rate and keyed-limiter parity fixtures",
)

const (
	rateLimiterSubsystem     = "dht_rate_limiter"
	keyedLimiterSubsystem    = "dht_keyed_limiter"
	rateLimiterGoldenSHA256  = "130b229c6fd4dd971d3c908a456495239edb933f5f6c357643eeb9252a2773a2"
	keyedLimiterGoldenSHA256 = "c6f143b898bbf64e6152879f888c088b7fe9f657af2241562f19fe3c3598cf61"
)

var rateLimiterFixtureIDs = [...]string{
	"allow_refill_exact",
	"reservation_cancel_before_action",
	"reservation_cancel_after_action_noop",
	"invalid_reservation_over_burst",
}

var keyedLimiterFixtureIDs = [...]string{
	"burst_then_one_each_interval",
	"each_key_has_its_own_tokens",
	"a_refused_wait_takes_no_token",
	"a_key_is_kept_until_it_has_all_its_tokens",
	"random_steps",
}

type rateLimiterFixture struct {
	ID        string              `json:"id"`
	Subsystem string              `json:"subsystem"`
	Input     rateLimiterInput    `json:"input"`
	Expected  rateLimiterExpected `json:"expected"`
}

type rateLimiterInput struct {
	LimitPerSecond float64           `json:"limitPerSecond"`
	Burst          int               `json:"burst"`
	TickNanos      int64             `json:"tickNanos"`
	AnchorUnixNano int64             `json:"anchorUnixNano"`
	Steps          []rateLimiterStep `json:"steps"`
}

type rateLimiterStep struct {
	Operation     string `json:"operation"`
	AtTick        int64  `json:"atTick"`
	Count         int    `json:"count"`
	ReservationID string `json:"reservationId"`
}

type rateLimiterExpected struct {
	Events []rateLimiterEvent `json:"events"`
}

type rateLimiterEvent struct {
	Operation             string `json:"operation"`
	AtTick                int64  `json:"atTick"`
	Count                 int    `json:"count"`
	ReservationID         string `json:"reservationId"`
	Allowed               bool   `json:"allowed"`
	ReservationOK         bool   `json:"reservationOk"`
	ReservationDelayNanos int64  `json:"reservationDelayNanos"`
	TokensBeforeMilli     int64  `json:"tokensBeforeMilli"`
	TokensAfterMilli      int64  `json:"tokensAfterMilli"`
}

type keyedLimiterFixture struct {
	ID        string              `json:"id"`
	Subsystem string              `json:"subsystem"`
	Input     keyedLimiterInput   `json:"input"`
	Expected  []keyedLimiterEvent `json:"expected"`
}

type keyedLimiterInput struct {
	EveryNanos int64              `json:"everyNanos"`
	Burst      int                `json:"burst"`
	Steps      []keyedLimiterStep `json:"steps"`
}

// keyedLimiterStep is one use of a key, that may wait for so long.
type keyedLimiterStep struct {
	Key          string `json:"key"`
	AtNanos      int64  `json:"atNanos"`
	LongestNanos int64  `json:"longestNanos"`
}

type keyedLimiterEvent struct {
	Allowed   bool  `json:"allowed"`
	WaitNanos int64 `json:"waitNanos"`
}

func TestGenerateDHTRatePolicyParity(t *testing.T) {
	rateFixtures := generateRateLimiterFixtures(t)
	keyedFixtures := generateKeyedLimiterFixtures(t)

	assertRateLimiterGoldens(t, rateFixtures)
	assertKeyedLimiterGoldens(t, keyedFixtures)

	reconcileRatePolicyFixture(
		t,
		filepath.Join("..", "..", "testdata", "parity", "dht", "rate_limiter.jsonl"),
		*updateDHTRatePolicyParity,
		rateLimiterGoldenSHA256,
		rateFixtures,
	)
	reconcileRatePolicyFixture(
		t,
		filepath.Join("..", "..", "testdata", "parity", "dht", "keyed_limiter.jsonl"),
		*updateDHTRatePolicyParity,
		keyedLimiterGoldenSHA256,
		keyedFixtures,
	)
}

func generateRateLimiterFixtures(t *testing.T) []rateLimiterFixture {
	t.Helper()
	const tick = 100 * time.Millisecond
	anchor := time.Unix(1_700_000_000, 123_000_000)
	scenarios := []struct {
		id    string
		steps []rateLimiterStep
	}{
		{
			id: "allow_refill_exact",
			steps: []rateLimiterStep{
				{Operation: "tokens", AtTick: 0},
				{Operation: "allow", AtTick: 0, Count: 2},
				{Operation: "allow", AtTick: 0, Count: 1},
				{Operation: "tokens", AtTick: 1},
				{Operation: "allow", AtTick: 1, Count: 1},
				{Operation: "tokens", AtTick: 5},
				{Operation: "allow", AtTick: 5, Count: 2},
			},
		},
		{
			id: "reservation_cancel_before_action",
			steps: []rateLimiterStep{
				{Operation: "reserve", AtTick: 0, Count: 2, ReservationID: "immediate"},
				{Operation: "reserve", AtTick: 0, Count: 2, ReservationID: "future"},
				{Operation: "cancel", AtTick: 1, ReservationID: "future"},
				{Operation: "reserve", AtTick: 1, Count: 2, ReservationID: "after_cancel"},
			},
		},
		{
			id: "reservation_cancel_after_action_noop",
			steps: []rateLimiterStep{
				{Operation: "reserve", AtTick: 0, Count: 2, ReservationID: "immediate"},
				{Operation: "reserve", AtTick: 0, Count: 2, ReservationID: "future"},
				{Operation: "cancel", AtTick: 3, ReservationID: "future"},
				{Operation: "reserve", AtTick: 3, Count: 2, ReservationID: "after_late_cancel"},
			},
		},
		{
			id: "invalid_reservation_over_burst",
			steps: []rateLimiterStep{
				{Operation: "reserve", AtTick: 0, Count: 3, ReservationID: "invalid"},
				{Operation: "cancel", AtTick: 0, ReservationID: "invalid"},
				{Operation: "tokens", AtTick: 0},
			},
		},
	}

	fixtures := make([]rateLimiterFixture, 0, len(scenarios))
	for index, scenario := range scenarios {
		if scenario.id != rateLimiterFixtureIDs[index] {
			t.Fatalf("rate scenario %d ID = %q, want %q", index, scenario.id, rateLimiterFixtureIDs[index])
		}
		input := rateLimiterInput{
			LimitPerSecond: 10,
			Burst:          2,
			TickNanos:      int64(tick),
			AnchorUnixNano: anchor.UnixNano(),
			Steps:          scenario.steps,
		}
		fixtures = append(fixtures, rateLimiterFixture{
			ID: scenario.id, Subsystem: rateLimiterSubsystem, Input: input,
			Expected: rateLimiterExpected{Events: runRateLimiterSteps(t, input)},
		})
	}
	return fixtures
}

func runRateLimiterSteps(t *testing.T, input rateLimiterInput) []rateLimiterEvent {
	t.Helper()
	limiter := rate.NewLimiter(rate.Limit(input.LimitPerSecond), input.Burst)
	anchor := time.Unix(0, input.AnchorUnixNano)
	tick := time.Duration(input.TickNanos)
	reservations := make(map[string]*rate.Reservation)
	events := make([]rateLimiterEvent, 0, len(input.Steps))
	for _, step := range input.Steps {
		at := anchor.Add(time.Duration(step.AtTick) * tick)
		event := rateLimiterEvent{
			Operation: step.Operation, AtTick: step.AtTick, Count: step.Count,
			ReservationID:     step.ReservationID,
			TokensBeforeMilli: tokensMilli(limiter.TokensAt(at)),
		}
		switch step.Operation {
		case "tokens":
		case "allow":
			event.Allowed = limiter.AllowN(at, step.Count)
		case "reserve":
			reservation := limiter.ReserveN(at, step.Count)
			reservations[step.ReservationID] = reservation
			event.ReservationOK = reservation.OK()
			event.ReservationDelayNanos = int64(reservation.DelayFrom(at))
		case "cancel":
			reservation, ok := reservations[step.ReservationID]
			if !ok {
				t.Fatalf("cancel references unknown reservation %q", step.ReservationID)
			}
			reservation.CancelAt(at)
		default:
			t.Fatalf("unknown rate operation %q", step.Operation)
		}
		event.TokensAfterMilli = tokensMilli(limiter.TokensAt(at))
		events = append(events, event)
	}
	return events
}

func generateKeyedLimiterFixtures(t *testing.T) []keyedLimiterFixture {
	t.Helper()

	const (
		every = 500 * time.Millisecond
		burst = 4
	)
	step := func(key string, at, longest time.Duration) keyedLimiterStep {
		return keyedLimiterStep{Key: key, AtNanos: int64(at), LongestNanos: int64(longest)}
	}
	one, other := "192.0.2.1", "192.0.2.2"

	scenarios := map[string][]keyedLimiterStep{}

	for i := range 8 {
		at := time.Duration(i) * time.Millisecond
		scenarios["burst_then_one_each_interval"] = append(scenarios["burst_then_one_each_interval"],
			step(one, at, time.Minute))
		scenarios["each_key_has_its_own_tokens"] = append(scenarios["each_key_has_its_own_tokens"],
			step([]string{one, other}[i%2], at, 0))
	}

	for i := range 12 {
		// Every second one has no time to wait, and the others get the place that it did not take.
		scenarios["a_refused_wait_takes_no_token"] = append(scenarios["a_refused_wait_takes_no_token"],
			step(one, time.Duration(i)*time.Millisecond, time.Duration(i%2)*time.Minute))
	}

	// We look for full buckets after two seconds. By then the first key has got back only two of its tokens.
	kept := []keyedLimiterStep{step(other, 0, 0)}
	for i := range 4 {
		kept = append(kept, step(one, time.Second+time.Duration(i)*time.Millisecond, 0))
	}

	kept = append(kept, step(other, 2*time.Second, 0))
	for i := range 5 {
		kept = append(kept, step(one, 2*time.Second+time.Duration(100+i)*time.Millisecond, 0))
	}

	scenarios["a_key_is_kept_until_it_has_all_its_tokens"] = kept

	random := rand.New(rand.NewPCG(1, 2))
	at := time.Duration(0)

	for range 1_000 {
		at += time.Duration(1+random.IntN(150)) * time.Millisecond
		scenarios["random_steps"] = append(scenarios["random_steps"],
			step(fmt.Sprintf("203.0.113.%d", random.IntN(3)), at, time.Duration(random.IntN(4))*400*time.Millisecond))
	}

	fixtures := make([]keyedLimiterFixture, 0, len(keyedLimiterFixtureIDs))

	for _, id := range keyedLimiterFixtureIDs {
		input := keyedLimiterInput{EveryNanos: int64(every), Burst: burst, Steps: scenarios[id]}
		fixtures = append(fixtures, keyedLimiterFixture{
			ID: id, Subsystem: keyedLimiterSubsystem, Input: input, Expected: runKeyedLimiterSteps(t, input),
		})
	}

	return fixtures
}

func runKeyedLimiterSteps(t *testing.T, input keyedLimiterInput) []keyedLimiterEvent {
	t.Helper()
	created := NewKeyedLimiter(time.Duration(input.EveryNanos), input.Burst, 0)
	limiter, ok := created.(*keyedLimiter)
	if !ok {
		t.Fatalf("NewKeyedLimiter returned %T, want production *keyedLimiter", created)
	}
	start := time.Unix(1_700_000_000, 0)
	events := make([]keyedLimiterEvent, 0, len(input.Steps))
	for _, step := range input.Steps {
		wait, allowed := limiter.take(
			step.Key, start.Add(time.Duration(step.AtNanos)), time.Duration(step.LongestNanos))
		events = append(events, keyedLimiterEvent{Allowed: allowed, WaitNanos: int64(wait)})
	}
	return events
}

func tokensMilli(tokens float64) int64 {
	return int64(math.Round(tokens * 1_000))
}

func assertRateLimiterGoldens(t *testing.T, fixtures []rateLimiterFixture) {
	t.Helper()
	if len(fixtures) != len(rateLimiterFixtureIDs) {
		t.Fatalf("rate fixture count = %d, want %d", len(fixtures), len(rateLimiterFixtureIDs))
	}
	for index, fixture := range fixtures {
		if fixture.ID != rateLimiterFixtureIDs[index] || fixture.Subsystem != rateLimiterSubsystem {
			t.Fatalf("unstable rate fixture %d: %#v", index, fixture)
		}
	}
}

func assertKeyedLimiterGoldens(t *testing.T, fixtures []keyedLimiterFixture) {
	t.Helper()
	if len(fixtures) != len(keyedLimiterFixtureIDs) {
		t.Fatalf("keyed fixture count = %d, want %d", len(fixtures), len(keyedLimiterFixtureIDs))
	}
	for index, fixture := range fixtures {
		if fixture.ID != keyedLimiterFixtureIDs[index] || fixture.Subsystem != keyedLimiterSubsystem {
			t.Fatalf("unstable keyed fixture %d: %#v", index, fixture)
		}
		if len(fixture.Input.Steps) == 0 || len(fixture.Expected) != len(fixture.Input.Steps) {
			t.Fatalf("keyed fixture %s has %d steps and %d results",
				fixture.ID, len(fixture.Input.Steps), len(fixture.Expected))
		}
	}
}

func reconcileRatePolicyFixture[T any](
	t *testing.T,
	path string,
	update bool,
	goldenSHA256 string,
	fixtures []T,
) {
	t.Helper()
	var generated bytes.Buffer
	encoder := json.NewEncoder(&generated)
	encoder.SetEscapeHTML(false)
	for _, fixture := range fixtures {
		if err := encoder.Encode(fixture); err != nil {
			t.Fatal(err)
		}
	}
	generatedBytes := generated.Bytes()
	if update {
		if err := os.WriteFile(path, generatedBytes, 0o644); err != nil {
			t.Fatalf("write rate fixture: %v", err)
		}
	}
	digest := sha256.Sum256(generatedBytes)
	digestHex := hex.EncodeToString(digest[:])
	if goldenSHA256 != "TODO" && digestHex != goldenSHA256 {
		t.Fatalf("generated rate fixture digest = %s, want independent golden %s", digestHex, goldenSHA256)
	}
	checked, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read rate fixture; rerun with -update-dht-rate-policy-parity: %v", err)
	}
	if !bytes.Equal(checked, generatedBytes) {
		t.Fatal("DHT rate fixture is stale; rerun with -update-dht-rate-policy-parity")
	}
}
