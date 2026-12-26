package responder

import (
	"encoding/binary"
	"net/netip"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/stretchr/testify/assert"
	"golang.org/x/time/rate"
)

func addrNumber(n int) netip.Addr {
	var ip [4]byte

	binary.BigEndian.PutUint32(ip[:], uint32(10<<24+n))

	return netip.AddrFrom4(ip)
}

// askedFor counts the keys that the limiter for each address is asked for.
type askedFor struct {
	concurrency.KeyedLimiter
	times int
}

func (a *askedFor) Allow(key string) bool {
	a.times++

	return a.KeyedLimiter.Allow(key)
}

func TestLimiterKnowsOnlyWhoMayGetAnAnswer(t *testing.T) {
	t.Parallel()

	each := &askedFor{KeyedLimiter: concurrency.NewKeyedLimiter(time.Hour, 10, 0)}
	l := &limiter{keyedLimiter: each, limiter: rate.NewLimiter(rate.Every(time.Hour), 20)}
	allowed := 0

	for n := range 10_000 {
		if l.Allow(addrNumber(n)) {
			allowed++
		}
	}

	assert.Equal(t, 20, allowed)
	assert.Equal(t, 20, each.times)
}

func TestLimiterForEachAddressAndForAll(t *testing.T) {
	t.Parallel()

	l := NewLimiter(rate.Every(time.Hour), 5, time.Hour, 3)
	allowed := map[int]int{}

	// What an address asks for beyond its own limit takes nothing from the others.
	for _, n := range []int{1, 2, 3} {
		for range 100 {
			if l.Allow(addrNumber(n)) {
				allowed[n]++
			}
		}
	}

	assert.Equal(t, map[int]int{1: 3, 2: 2}, allowed)
}
