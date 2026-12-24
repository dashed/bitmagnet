package banning

import (
	"testing"

	mi "github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUtf8Checker(t *testing.T) {
	t.Parallel()

	v1 := func(path ...string) mi.Info {
		return mi.Info{Name: "some name", Files: []mi.FileInfo{
			{Length: 1, Path: []string{"a"}}, {Length: 1, Path: path},
		}}
	}
	v2 := func(dir, file string) mi.Info {
		tree := mi.FileTree{Dir: map[string]mi.FileTree{
			"a": {}, dir: {Dir: map[string]mi.FileTree{"b": {}, file: {}}},
		}}

		return mi.Info{Name: "some name", MetaVersion: 2, PieceLength: 1, FileTree: tree}
	}

	for _, name := range []string{"plain", "naïve \u65e5\u672c.mkv"} {
		require.NoError(t, utf8Checker{}.Check(v1("dir", name)))
		require.NoError(t, utf8Checker{}.Check(v2("dir", name)))
		require.NoError(t, utf8Checker{}.Check(v2(name, "file")))
	}

	for _, name := range []string{"a\xffb", "a\x00b"} {
		for _, info := range []mi.Info{
			{Name: name}, v1("dir", name), v1(name, "file"), v2("dir", name), v2(name, "file"),
		} {
			assert.Error(t, utf8Checker{}.Check(info), "%v", info)
		}
	}
}
