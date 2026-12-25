package untrusted_test

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nested(depth int) string {
	return strings.Repeat("l", depth) + strings.Repeat("e", depth)
}

func check(data string) error {
	_, _, err := untrusted.Check([]byte(data))
	return err
}

func TestCheck(t *testing.T) {
	t.Parallel()

	for _, ok := range []string{
		"i0e", "i-1e", "0:", "3:abc", "le", "de", "d1:ali1ei2eee",
		"d1:ad1:bi1eee and what follows it",
		nested(untrusted.MaxDepth),
		"l" + strings.Repeat(nested(untrusted.MaxDepth-1), 3) + "e",
		"i-9223372036854775808e",
	} {
		require.NoError(t, check(ok), ok)
	}

	for bad, want := range map[string]error{
		"":                                   untrusted.ErrIncomplete,
		"l":                                  untrusted.ErrIncomplete,
		"i1":                                 untrusted.ErrIncomplete,
		"3":                                  untrusted.ErrIncomplete,
		"3:ab":                               untrusted.ErrStringSize,
		"l3:ae":                              untrusted.ErrStringSize,
		"134217727:":                         untrusted.ErrStringSize,
		"x":                                  untrusted.ErrUnknownType,
		"e":                                  untrusted.ErrUnknownType,
		"e6:lengthi1ee":                      untrusted.ErrUnknownType,
		nested(untrusted.MaxDepth + 1):       untrusted.ErrTooDeep,
		nested(1000):                         untrusted.ErrTooDeep,
		"i" + strings.Repeat("1", 100) + "e": untrusted.ErrIntTooLong,
	} {
		require.ErrorIs(t, check(bad), want, bad)
	}

	megabytes := "10000000:" + strings.Repeat("a", 10_000_000)
	require.NoError(t, check(strings.Repeat("l", 16)+megabytes+strings.Repeat("e", 16)))
	require.ErrorIs(
		t,
		check(strings.Repeat("l", 17)+megabytes+strings.Repeat("e", 17)),
		untrusted.ErrTooMuch,
	)

	require.Error(t, check("99999999999999999999:a"))
	require.Error(t, check("1x:a"))
}

// Whatever the decoder takes, the check has to let through: it must not cost us a good message.
func TestCheckLetsThroughWhatTheDecoderTakes(t *testing.T) {
	t.Parallel()

	samples := []string{
		"d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:aa1:y1:qe",
		"d1:ad2:id20:aaaaaaaaaaaaaaaaaaaa9:info_hash20:bbbbbbbbbbbbbbbbbbbb12:implied_porti1e" +
			"4:porti6881e5:token3:abce1:q13:announce_peer1:t2:aa1:v4:LT\x01\x021:y1:qe",
		"d2:ip6:abcdef1:rd2:id20:aaaaaaaaaaaaaaaaaaaa5:nodes26:abcdefghijklmnopqrstuvwxyz5:token2:tt" +
			"6:valuesl6:abcdef18:abcdefghijklmnopqree1:t2:aa1:y1:re",
		"d1:eli201e5:errore1:t2:aa1:y1:ee",
	}

	files, err := filepath.Glob("../metainfo/testdata/*.torrent")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, file := range files {
		b, err := os.ReadFile(file)
		require.NoError(t, err)

		if len(b) < 1<<20 {
			samples = append(samples, string(b))
		}
	}

	random := rand.New(rand.NewPCG(1, 2))
	taken, refused := 0, 0

	for range 20_000 {
		b := []byte(samples[random.IntN(4)])
		if random.IntN(50) == 0 {
			b = []byte(samples[random.IntN(len(samples))])
		}

		for range random.IntN(4) {
			at := random.IntN(len(b))

			switch random.IntN(3) {
			case 0:
				b[at] = "0123456789:deil-x"[random.IntN(17)]
			case 1:
				b = append(b[:at:at], b[min(len(b), at+1+random.IntN(3)):]...)
			default:
				b = append(b[:at+1:at+1], b[at:]...)
				b[at] = "0123456789:deil-x"[random.IntN(17)]
			}

			if len(b) == 0 {
				b = []byte("e")
			}
		}

		if decodes(b) {
			taken++

			require.NoError(t, check(string(b)), "%q", b)
		} else {
			refused++
		}
	}

	assert.Greater(t, taken, 1_000)
	assert.Greater(t, refused, 1_000)
}

// decodes reports whether the decoder takes the bytes for one of the things that we read with it.
func decodes(b []byte) bool {
	var (
		msg     dht.Msg
		info    metainfo.Info
		torrent struct {
			Info metainfo.Info `bencode:"info"`
		}
		anything any
	)

	for _, target := range []any{&msg, &info, &torrent, &anything} {
		if unmarshal(b, target) == nil {
			return true
		}
	}

	return false
}

func unmarshal(b []byte, target any) (err error) {
	defer untrusted.Recover(&err)

	return bencode.Unmarshal(b, target)
}

func TestRecover(t *testing.T) {
	t.Parallel()

	fail := func() (err error) {
		defer untrusted.Recover(&err)

		var address dht.NodeAddr

		// As the decoder did with an address without bytes.
		return bencode.Unmarshal([]byte("i1e"), &address.IP[address.Port])
	}

	err := fail()

	var panicked interface{ Panicked() any }

	require.ErrorAs(t, err, &panicked)
	assert.Contains(t, err.Error(), "index out of range")
	assert.NoError(t, unmarshal([]byte("i1e"), new(int)))
}
