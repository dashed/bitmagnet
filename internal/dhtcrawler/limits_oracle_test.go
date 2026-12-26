package dhtcrawler

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/ktable"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// limitsOracleEnv makes the test binary answer questions instead of testing.
const limitsOracleEnv = "BITMAGNET_LIMITS_ORACLE_SERVE"

// TestLimitsOracle answers the questions of the Rust port, one JSON request per input line and one JSON
// answer per output line, until the end of input. See
// bitmagnet-rs/crates/bitmagnet-live-parity/tests/crawler_limits.rs.
func TestLimitsOracle(t *testing.T) {
	t.Parallel()

	if os.Getenv(limitsOracleEnv) == "" {
		t.Skipf("set %s to serve", limitsOracleEnv)
	}

	require.NoError(t, serveLimitsOracle(os.Stdin, os.Stdout))
}

type limitsRequest struct {
	// Peers are those of one reply. The answer is the ones that the crawler takes.
	Peers []netip.AddrPort `json:"peers"`
	// AsksAt has the times, in milliseconds, at which somebody wants to ask the same address. The answer has
	// how long each waits for its turn, or null if it is refused.
	AsksAt []int64 `json:"asks_at"`
	// The policy for that: one turn each Interval, Burst at once, and nobody waits longer than LongestWait.
	Interval    int64 `json:"interval"`
	Burst       int   `json:"burst"`
	LongestWait int64 `json:"longest_wait"`
	// Nodes are those of a table, and Limit is how many of them the crawler asks for hashes at once. The
	// answer has their places in this list: Due are all that it may ask, and Asked are those that it would.
	Nodes []nodeOfTable `json:"nodes"`
	Limit int           `json:"limit"`
}

type nodeOfTable struct {
	// Answered is true if it has just answered something.
	Answered bool `json:"answered"`
	// Samples says whether it knows the question for hashes, or null if nobody knows that.
	Samples *bool `json:"samples"`
	// Next is in how many seconds it may be asked again, or null if it has never been asked.
	Next *int64 `json:"next"`
}

type nodesToAsk struct {
	Due   []int `json:"due"`
	Asked []int `json:"asked"`
}

var errLimitsOracle = errors.New("neither peers nor times nor nodes")

func serveLimitsOracle(in io.Reader, out io.Writer) error {
	lines := bufio.NewScanner(in)
	lines.Buffer(nil, 1<<24)

	answers := json.NewEncoder(out)

	for lines.Scan() {
		var request limitsRequest
		if err := json.Unmarshal(lines.Bytes(), &request); err != nil {
			return fmt.Errorf("decode the request: %w", err)
		}

		var answer any

		switch {
		case request.Peers != nil:
			answer = somePeers(request.Peers)
		case request.AsksAt != nil:
			answer = turns(request)
		case request.Nodes != nil:
			answer = nodesThatAreDue(request)
		default:
			return errLimitsOracle
		}

		if err := answers.Encode(answer); err != nil {
			return fmt.Errorf("encode the answer: %w", err)
		}
	}

	return lines.Err()
}

// turns asks the limiter that the server has for its queries.
func turns(request limitsRequest) []*int64 {
	clock := &oracleClock{}
	limiter := concurrency.NewKeyedLimiterWithClock(
		clock,
		time.Duration(request.Interval)*time.Millisecond,
		request.Burst,
		time.Duration(request.LongestWait)*time.Millisecond,
	)
	start := time.Unix(1_000_000, 0)
	waits := make([]*int64, len(request.AsksAt))

	for i, at := range request.AsksAt {
		clock.now = start.Add(time.Duration(at) * time.Millisecond)
		clock.waited = 0

		if limiter.Wait(context.Background(), "192.0.2.1") != nil {
			continue
		}

		nanos := clock.waited.Nanoseconds()
		waits[i] = &nanos
	}

	return waits
}

func nodesThatAreDue(request limitsRequest) nodesToAsk {
	table := ktable.New(ktable.Params{NodeID: protocol.ID{}}).Table

	for i, n := range request.Nodes {
		number := byte(i + 1)

		var options []ktable.NodeOption
		if n.Answered {
			options = append(options, ktable.NodeResponded())
		}

		if n.Samples != nil {
			options = append(options, ktable.NodeBep51Support(*n.Samples))
		}

		if n.Next != nil {
			next := time.Now().Add(time.Duration(*n.Next) * time.Second)
			options = append(options, ktable.NodeSampleInfoHashesRes(1, 1, next))
		}

		table.BatchCommand(ktable.PutNode{
			ID:      protocol.ID{19: number},
			Addr:    netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, number}), 6881),
			Options: options,
		})
	}

	places := func(limit int) []int {
		nodes := table.GetNodesForSampleInfoHashes(limit)
		places := make([]int, len(nodes))

		for i, n := range nodes {
			places[i] = int(n.ID()[19]) - 1
		}

		return places
	}

	return nodesToAsk{Due: places(len(request.Nodes)), Asked: places(request.Limit)}
}

// oracleClock doesn't wait, and only says for how long it would have to.
type oracleClock struct {
	now    time.Time
	waited time.Duration
}

func (c *oracleClock) Now() time.Time { return c.now }

func (c *oracleClock) Sleep(_ context.Context, wait time.Duration) error {
	c.waited = wait

	return nil
}

func TestLimitsOracleAnswers(t *testing.T) {
	t.Parallel()

	for request, want := range map[string]string{
		`{"peers":[]}`:              `[]`,
		`{"peers":["192.0.2.1:1"]}`: `["192.0.2.1:1"]`,
		`{"asks_at":[0,0,0,500],"interval":1000,"burst":1,"longest_wait":1000}`:     `[0,1000000000,null,null]`,
		`{"asks_at":[0,0,0,1000],"interval":1000,"burst":1,"longest_wait":1000}`:    `[0,1000000000,null,1000000000]`,
		`{"asks_at":[0,0,0,0,0],"interval":1000,"burst":4,"longest_wait":999}`:      `[0,0,0,0,null]`,
		`{"asks_at":[0,0,0,0,0,500],"interval":1000,"burst":4,"longest_wait":1500}`: `[0,0,0,0,1000000000,1500000000]`,
		`{"nodes":[],"limit":1}`: `{"due":[],"asked":[]}`,
		`{"nodes":[{"answered":true},{"samples":false},{"next":60},{"samples":true,"next":-60}],"limit":2}`: `{"due":[3],"asked":[3]}`,
	} {
		var out strings.Builder

		require.NoError(t, serveLimitsOracle(strings.NewReader(request), &out), request)
		assert.JSONEq(t, want, out.String(), request)
	}

	require.ErrorIs(t, serveLimitsOracle(strings.NewReader(`{}`), io.Discard), errLimitsOracle)
}
