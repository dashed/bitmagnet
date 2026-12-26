package dhtcrawler

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sleepingTime is a clock that goes on as soon as everybody sleeps. It wakes one after the other, so half an
// hour takes seconds, and is the same each time.
type sleepingTime struct {
	mutex    sync.Mutex
	now      time.Time
	awake    int
	order    int
	sleepers sleepers
}

type sleeper struct {
	at    time.Time
	order int
	wake  chan struct{}
}

type sleepers []sleeper

func (s sleepers) Len() int      { return len(s) }
func (s sleepers) Swap(i, j int) { s[i], s[j] = s[j], s[i] }

func (s sleepers) Less(i, j int) bool {
	return s[i].at.Before(s[j].at) || s[i].at.Equal(s[j].at) && s[i].order < s[j].order
}

func (s *sleepers) Push(x any) { *s = append(*s, x.(sleeper)) }

func (s *sleepers) Pop() any {
	last := (*s)[len(*s)-1]
	*s = (*s)[:len(*s)-1]

	return last
}

func (t *sleepingTime) Now() time.Time {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	return t.now
}

func (t *sleepingTime) Sleep(_ context.Context, wait time.Duration) error {
	t.mutex.Lock()

	s := sleeper{at: t.now.Add(wait), order: t.order, wake: make(chan struct{})}
	t.order++

	heap.Push(&t.sleepers, s)
	t.oneLess()
	t.mutex.Unlock()

	<-s.wake

	return nil
}

func (t *sleepingTime) leave() {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	t.oneLess()
}

func (t *sleepingTime) oneLess() {
	t.awake--

	if t.awake == 0 && len(t.sleepers) > 0 {
		next := heap.Pop(&t.sleepers).(sleeper)
		t.now, t.awake = next.at, 1

		close(next.wake)
	}
}

// networkOnClock is what peers do: most are silent until we give up, some refuse, and few have the metadata.
// A busy address has all of it.
type networkOnClock struct {
	clock *sleepingTime
}

var (
	busyAddresses = netip.MustParsePrefix("192.0.2.0/24")
	errSilent     = errors.New("no answer")
)

func (n networkOnClock) Request(
	ctx context.Context,
	_ protocol.ID,
	peer netip.AddrPort,
) (metainforequester.Response, error) {
	kind := binary.BigEndian.Uint32(peer.Addr().AsSlice()) * 2654435761 >> 16 % 10

	switch {
	case busyAddresses.Contains(peer.Addr()) || kind == 0:
		return metainforequester.Response{}, n.clock.Sleep(ctx, time.Second)
	case kind < 3:
		_ = n.clock.Sleep(ctx, 100*time.Millisecond)
	default:
		_ = n.clock.Sleep(ctx, 3*time.Second)
	}

	return metainforequester.Response{}, errSilent
}

// limitedBy is the requester with a limiter of the test.
type limitedBy struct {
	metainforequester.Requester
	limiter concurrency.KeyedLimiter
}

func (l limitedBy) Request(
	ctx context.Context,
	hash protocol.ID,
	peer netip.AddrPort,
) (metainforequester.Response, error) {
	if err := l.limiter.Wait(ctx, peer.Addr().String()); err != nil {
		return metainforequester.Response{}, err
	}

	return l.Requester.Request(ctx, hash, peer)
}

// hashesDone is how many hashes the workers get done. There are always more than they can ask for, each with three
// peers of its own. In addition there are ten more each second for each busy address, and that is their only peer.
type hashesDone struct {
	ordinary, foundAtBusy int
}

type requesterLimit func(metainforequester.Requester, *sleepingTime) metainforequester.Requester

func crawlFor(t *testing.T, length time.Duration, places int, busyAddrs int, limit requesterLimit) (done hashesDone) {
	t.Helper()

	const busyEachSecond = 10

	ordinaryEachSecond := places / 4
	clock := &sleepingTime{now: time.Now(), awake: places}
	end := clock.now.Add(length)

	c, _ := replyCrawler(replies{})
	c.banningChecker = allowAll{}
	c.metainfoRequester = limit(networkOnClock{clock}, clock)

	busy := busyAddrs * busyEachSecond
	each := ordinaryEachSecond + busy

	var (
		mutex   sync.Mutex
		count   uint32
		arrives = clock.now
		workers sync.WaitGroup
	)

	gap := time.Second / time.Duration(each)
	// As many hashes wait as come in this time. If it's more, the next one comes later.
	longestQueue := time.Duration(places/4) * gap
	next := func() (peers []netip.AddrPort, wait time.Duration) {
		mutex.Lock()
		defer mutex.Unlock()

		count++
		now := clock.Now()
		arrives = arrives.Add(gap)

		if earliest := now.Add(-longestQueue); arrives.Before(earliest) {
			arrives = earliest
		}

		// This mixes them evenly.
		if n := int(count) * 37 % each; n < busy {
			addr := netip.AddrFrom4([4]byte{192, 0, 2, byte(n % busyAddrs)})
			return []netip.AddrPort{netip.AddrPortFrom(addr, uint16(count))}, arrives.Sub(now)
		}

		for n := range uint32(3) {
			var ip [4]byte

			binary.BigEndian.PutUint32(ip[:], 10<<24+count*3+n)
			peers = append(peers, netip.AddrPortFrom(netip.AddrFrom4(ip), 1))
		}

		return peers, arrives.Sub(now)
	}

	for n := range places {
		workers.Add(1)

		go func() {
			defer workers.Done()
			defer clock.leave()

			_ = clock.Sleep(context.Background(), time.Duration(n)*time.Microsecond)

			for clock.Now().Before(end) {
				peers, wait := next()
				if wait > 0 {
					_ = clock.Sleep(context.Background(), wait)
				}

				_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, peers)

				mutex.Lock()

				if len(peers) == 3 {
					done.ordinary++
				} else if err == nil {
					done.foundAtBusy++
				}

				mutex.Unlock()
			}
		}()
	}

	workers.Wait()

	return done
}

func TestBusyAddressTakesNoPlacesFromOthers(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("three times half an hour of 400 workers")
	}

	limited := func(r metainforequester.Requester, clock *sleepingTime) metainforequester.Requester {
		requester, _ := metainforequester.WithLimit(r, clock)
		return requester
	}

	if withRaceDetector {
		// Every step takes many times longer with it. So this is only about what the workers share.
		done := crawlFor(t, time.Minute, 40, 1, limited)
		assert.InDelta(t, 2*60, done.foundAtBusy, 10)

		return
	}

	const (
		halfAnHour = 30 * time.Minute
		places     = 400
	)

	quiet := crawlFor(t, halfAnHour, places, 0, limited)
	// What all 400 can do, give or take.
	require.Greater(t, quiet.ordinary, 100_000)

	busy := crawlFor(t, halfAnHour, places, 1, limited)
	t.Logf("quiet %+v, with a busy address %+v", quiet, busy)
	assert.Greater(t, busy.ordinary, quiet.ordinary*97/100)
	// It gets two each second, and no more.
	assert.InDelta(t, 2*30*60, busy.foundAtBusy, 40)

	// Without a limit of its own for the wait, a request waits for as long as there is time for the hash. This
	// shows that the test sees the difference.
	patient := crawlFor(t, halfAnHour, places, 1, func(
		r metainforequester.Requester,
		clock *sleepingTime,
	) metainforequester.Requester {
		return limitedBy{
			Requester: r,
			limiter:   concurrency.NewKeyedLimiterWithClock(clock, time.Second/2, 4, maxTimePerHash),
		}
	})
	t.Logf("with a long wait %+v", patient)
	assert.Less(t, patient.ordinary, quiet.ordinary*40/100)
}

// Whoever only has peers at busy addresses gives up at once, and says so.
func TestAllPeersAtBusyAddresses(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		answers []error
		asked   int
		result  string
	}{
		{"all are busy", []error{
			concurrency.ErrBusy, concurrency.ErrBusy, concurrency.ErrBusy,
			concurrency.ErrBusy, concurrency.ErrBusy, concurrency.ErrBusy,
		}, 0, "busy"},
		{"the next one has it", []error{concurrency.ErrBusy, nil}, 1, "found"},
		{"the second turn helps", []error{
			concurrency.ErrBusy, errSilent, errSilent, nil,
		}, 3, "found"},
		{"nobody has it", []error{errSilent, errSilent, errSilent}, 3, "none"},
		{"a private address isn't asked", []error{outbound.ErrRefused, errSilent, nil}, 2, "found"},
		{"all addresses are private", []error{
			outbound.ErrRefused, outbound.ErrRefused, outbound.ErrRefused,
		}, 0, "none"},
		{"the busy one doesn't have it", []error{
			errSilent, concurrency.ErrBusy, errSilent, errSilent,
		}, 3, "none"},
		{"one stays busy", []error{
			errSilent, concurrency.ErrBusy, errSilent, concurrency.ErrBusy,
		}, 2, "busy"},
		{"no second turn for a torrent that we don't take", []error{concurrency.ErrBusy, errRefused}, 1, "refused"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			c, _ := replyCrawler(replies{})
			c.banningChecker = allowAll{}
			calls := 0
			c.metainfoRequester = requesterFunc(func(context.Context) error {
				calls++
				if calls > len(test.answers) {
					return errors.New("nobody else is left")
				}

				return test.answers[calls-1]
			})

			peers := numberedPeers(3)
			_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, peers)
			assert.Equal(t, slices.Contains(test.answers, nil), err == nil)
			assert.Len(t, test.answers, calls)
			assert.Equal(t, numberedPeers(3), peers)

			registry := prometheus.NewRegistry()
			require.NoError(t, registry.Register(c.peersAsked))

			families, err := registry.Gather()
			require.NoError(t, err)
			require.Len(t, families, 1)
			require.Len(t, families[0].GetMetric(), 1)

			metric := families[0].GetMetric()[0]
			assert.Equal(t, test.result, metric.GetLabel()[0].GetValue())
			assert.InDelta(t, test.asked, metric.GetHistogram().GetSampleSum(), 0)
		})
	}
}
