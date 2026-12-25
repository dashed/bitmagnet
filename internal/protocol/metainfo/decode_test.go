package metainfo_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	ami "github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parse returns the info, and the cost that it was read for.
func parse(info []byte) (parsed metainfo.ParsedInfo, cost int, err error) {
	parsed, err = metainfo.ParseMetaInfoWithin(v2Short(info), info, func(size int) error {
		cost = size
		return nil
	})

	return parsed, cost, err
}

// randomInfo writes infos with all keys that we read and some that we don't. Most of them are valid.
type randomInfo struct {
	*rand.Rand
	bytes.Buffer
}

func (r *randomInfo) str(s string) { _, _ = fmt.Fprintf(r, "%d:%s", len(s), s) }

func (r *randomInfo) name() string {
	return []string{"a", "b", "c.mkv", "", "naïve", "\xff", "length", "a longer name"}[r.Intn(8)]
}

// mistake is true once in a while.
func (r *randomInfo) mistake() bool { return r.Intn(300) == 0 }

func (r *randomInfo) length() {
	r.str("length")

	switch r.Intn(300) {
	case 0:
		r.str("7")
	case 1:
		_, _ = r.WriteString("i-7e")
	default:
		_, _ = fmt.Fprintf(r, "i%de", r.Intn(1_000_000))
	}
}

func (r *randomInfo) unknown(depth int) {
	switch r.Intn(4) {
	case 0:
		r.str(r.name())
	case 1:
		_, _ = fmt.Fprintf(r, "i%de", r.Int63())
	default:
		if depth > 2 {
			_, _ = r.WriteString("le")
			return
		}

		_ = r.WriteByte('l')

		for range r.Intn(3) {
			r.unknown(depth + 1)
		}

		_ = r.WriteByte('e')
	}
}

func (r *randomInfo) path(key string) {
	r.str(key)
	_ = r.WriteByte('l')

	for range 1 + r.Intn(3) {
		if r.mistake() {
			r.unknown(0)
		} else {
			r.str(r.name())
		}
	}

	_ = r.WriteByte('e')
}

func (r *randomInfo) files() {
	r.str("files")
	_ = r.WriteByte('l')

	for range r.Intn(5) {
		_ = r.WriteByte('d')

		if r.Intn(10) == 0 {
			r.str("attr")
			r.str([]string{"p", "l", "x", "hl"}[r.Intn(4)])
		}

		if !r.mistake() {
			r.length()
		}

		if !r.mistake() {
			r.path("path")
		}

		if r.Intn(5) == 0 {
			r.path("path.utf-8")
		}

		if r.Intn(5) == 0 {
			r.str("sha1")

			if r.mistake() {
				r.unknown(0)
			} else {
				r.str(r.name())
			}
		}

		_ = r.WriteByte('e')
	}

	_ = r.WriteByte('e')
}

func (r *randomInfo) tree(depth int) {
	_ = r.WriteByte('d')

	if depth > 0 && (depth > 3 || r.Intn(2) == 0) {
		r.str("")
		_ = r.WriteByte('d')

		if !r.mistake() {
			r.length()
		}

		if r.Intn(2) == 0 {
			r.str("pieces root")
			r.str(strings.Repeat("r", 32))
		}

		if r.Intn(9) == 0 {
			r.str("zzz")
			r.unknown(0)
		}

		_ = r.WriteByte('e')
	} else {
		for _, name := range []string{"a", "b", "dir", "c.mkv"}[:1+r.Intn(4)] {
			r.str(name)
			r.tree(depth + 1)
		}
	}

	_ = r.WriteByte('e')
}

func (r *randomInfo) info() []byte {
	r.Reset()
	_ = r.WriteByte('d')

	if r.Intn(3) == 0 {
		r.str("aaa")
		r.unknown(0)
	}

	if r.Intn(2) == 0 {
		r.tree2()
	}

	if r.Intn(2) == 0 {
		r.files()
	} else {
		r.length()
	}

	if r.Intn(2) == 0 {
		r.str("meta version")
		_, _ = fmt.Fprintf(r, "i%de", 1+r.Intn(2))
	}

	r.str("name")
	r.str(r.name())

	if r.Intn(4) == 0 {
		r.str("name.utf-8")
		r.str(r.name())
	}

	r.str("piece length")
	_, _ = r.WriteString("i16384e")
	r.str("pieces")
	r.str(strings.Repeat("p", 20*r.Intn(3)))

	if r.Intn(4) == 0 {
		r.str("private")
		_, _ = fmt.Fprintf(r, "i%de", r.Intn(2))
	}

	if r.Intn(4) == 0 {
		r.str("source")
		r.str(r.name())
	}

	_ = r.WriteByte('e')

	info := bytes.Clone(r.Bytes())

	// Some are damaged.
	if r.Intn(10) == 0 {
		info[r.Intn(len(info))] = "de0:1il9x"[r.Intn(9)]
	}

	return info
}

func (r *randomInfo) tree2() {
	r.str("file tree")
	r.tree(0)
}

// Every info that is accepted is read as the library reads it, and one that isn't has a reason.
func TestInfoIsReadLikeTheLibraryDoes(t *testing.T) {
	t.Parallel()

	const (
		infos   = 20_000
		reasons = "no length|no path|negative size|no piece length|pieces root|bencode"
	)

	r := &randomInfo{Rand: rand.New(rand.NewSource(1))}
	both, onlyLibrary, onlyWe := 0, 0, 0

	for range infos {
		raw := r.info()
		got, _, err := parse(raw)

		var panicked interface{ Panicked() any }

		require.NotErrorAs(t, err, &panicked, "%q", raw)

		want, wantErr := libraryInfo(raw)

		switch {
		case err == nil && wantErr == nil:
			both++

			require.Equal(t, withoutUnread(want), withoutUnread(got.Info), "%q", raw)
			require.Equal(t, want.HasV1(), got.InfoHashV1 != nil, "%q", raw)
		case wantErr == nil:
			onlyLibrary++

			require.Regexp(t, reasons, err.Error(), "%q", raw)
		case err == nil:
			// Only a value that we don't read can be wrong there.
			onlyWe++
		}
	}

	t.Logf("%d read by both, %d only by the library, %d only by us", both, onlyLibrary, onlyWe)
	assert.Greater(t, both, infos/2)
	assert.Positive(t, onlyLibrary)
	assert.Less(t, onlyWe, infos/50)
}

func libraryInfo(raw []byte) (info ami.Info, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = errors.New("panic")
		}
	}()

	err = bencode.Unmarshal(raw, &info)

	return info, err
}

// withoutUnread takes out what we don't read, and makes no difference between no map and an empty one.
func withoutUnread(info ami.Info) ami.Info {
	info.ExtendedFileAttrs = ami.ExtendedFileAttrs{}

	if info.Files != nil {
		files := make([]ami.FileInfo, len(info.Files))

		for i, file := range info.Files {
			file.ExtendedFileAttrs = ami.ExtendedFileAttrs{}
			files[i] = file
		}

		info.Files = files
	}

	info.FileTree = withoutEmptyMaps(info.FileTree)

	return info
}

func withoutEmptyMaps(tree ami.FileTree) ami.FileTree {
	if len(tree.Dir) == 0 {
		tree.Dir = nil
		return tree
	}

	dir := make(map[string]ami.FileTree, len(tree.Dir))
	for name, sub := range tree.Dir {
		dir[name] = withoutEmptyMaps(sub)
	}

	tree.Dir = dir

	return tree
}

func TestCostIsLimitedByTheSize(t *testing.T) {
	t.Parallel()

	const size = 2_000_000

	repeat := func(s string) string { return strings.Repeat(s, size/len(s)) }
	end := "4:name9:some name12:piece lengthi16384e6:pieces0:e"

	for name, raw := range map[string]string{
		"files without anything":   "d5:filesl" + repeat("de") + "e" + end,
		"files without a path":     "d5:filesl" + repeat("d6:lengthi5ee") + "e" + end,
		"files with an empty path": "d5:filesl" + repeat("d6:lengthi5e4:pathlee") + "e" + end,
		"files without a length":   "d5:filesl" + repeat("d4:pathl1:aee") + "e" + end,
		"empty directories": "d9:file tree" + strings.Repeat("d1:a", 40) + "d" +
			sameDepth("%07d", "de", size/12) + "e" + strings.Repeat("e", 40) + v2Tail,
		"files in a tree without a length": "d9:file treed" + sameDepth("%07d", "d0:dee", size/15) + "e" + v2Tail,
		"directories with one directory each": "d9:file treed" +
			sameDepth("%07d", strings.Repeat("d1:a", 30)+"d0:d6:lengthi5eee"+strings.Repeat("e", 30), size/180) +
			"e" + v2Tail,
	} {
		_, _, err := parse([]byte(raw))
		require.Error(t, err, name)
	}

	// What nobody reads costs nothing but its bytes.
	for _, value := range []string{"le", "de", "0:", "i1e", "d0:0:e", "9:123456789"} {
		raw := "d1:al" + repeat(value) + "e6:lengthi5000e" + end
		_, cost, err := parse([]byte(raw))
		require.NoError(t, err)
		assert.Equal(t, 2*len(raw), cost)
	}
}

// sameDepth writes numbered keys with the same value.
func sameDepth(format, value string, n int) string {
	var b strings.Builder

	for i := range n {
		key := fmt.Sprintf(format, i)
		_, _ = fmt.Fprintf(&b, "%d:%s%s", len(key), key, value)
	}

	return b.String()
}

// The most files that fit into 10 MiB, as real torrents have them.
func TestVeryManyRealFiles(t *testing.T) {
	t.Parallel()

	const most = 10*1024*1024 - 1

	files := func(format string, size int) (string, int) {
		var b strings.Builder

		n := 0
		for ; b.Len() < size; n++ {
			_, _ = fmt.Fprintf(&b, format, n)
		}

		return b.String(), n
	}

	for name, format := range map[string]string{
		"short names":  "d6:lengthi123456e4:pathl10:%06d.jpgee",
		"long names":   "d6:lengthi1234567e4:pathl12:some folder.37:some longer name of a file %06d.jpgee",
		"three levels": "d6:lengthi12345e4:pathl8:some dir9:other dir10:%06d.txtee",
	} {
		list, n := files(format, most-200)
		raw := "d5:filesl" + list + "e4:name9:some name12:piece lengthi16384e6:pieces0:e"
		require.LessOrEqual(t, len(raw), most, name)

		parsed, cost, err := parse([]byte(raw))
		require.NoError(t, err, name)
		assert.Len(t, parsed.Info.Files, n)
		assert.Less(t, cost, 256*1024*1024, name)
	}

	tree, n := files("10:%06d.jpgd0:d6:lengthi123456e11:pieces root32:0123456789abcdef0123456789abcdefee", most-200)
	raw := "d9:file treed" + tree + "e" + v2Tail
	parsed, cost, err := parse([]byte(raw))
	require.NoError(t, err)
	assert.Len(t, parsed.Info.UpvertedFiles(), n)
	assert.Less(t, cost, 256*1024*1024)
}

// An error says whether another peer can have anything better.
func TestErrorOfAnInfoWithTheRightHashIsARefusal(t *testing.T) {
	t.Parallel()

	good := "d6:lengthi5e4:name1:x12:piece lengthi16384e6:pieces0:e"
	noRoom := fmt.Errorf("later: %w", untrusted.ErrNoRoom)

	for name, test := range map[string]struct {
		info    string
		hash    protocol.ID
		reserve error
		refused bool
		err     error
	}{
		"good":              {info: good},
		"another hash":      {info: good, hash: protocol.ID{1}, err: nil},
		"no room":           {info: good, reserve: noRoom, err: untrusted.ErrNoRoom},
		"never fits":        {info: good, reserve: untrusted.ErrNeverFits, refused: true, err: untrusted.ErrNeverFits},
		"no bencode":        {info: "d6:length", refused: true},
		"more behind it":    {info: good + "i1e", refused: true, err: untrusted.ErrTrailing},
		"a file of no size": {info: "d5:filesld4:pathl1:aeee4:name1:x12:piece lengthi16384e6:pieces0:e", refused: true},
		"a negative size":   {info: "d6:lengthi-5e4:name1:x12:piece lengthi16384e6:pieces0:e", refused: true},
	} {
		hash := test.hash
		if hash == (protocol.ID{}) {
			hash = v1Hash([]byte(test.info))
		}

		_, err := metainfo.ParseMetaInfoWithin(hash, []byte(test.info), func(int) error { return test.reserve })
		assert.Equal(t, name == "good", err == nil, name)
		assert.Equal(t, test.refused, errors.Is(err, metainfo.ErrRefused), name)

		if test.err != nil {
			require.ErrorIs(t, err, test.err, name)
		}
	}
}
