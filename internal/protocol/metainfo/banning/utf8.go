package banning

import (
	"errors"
	"strings"
	"unicode/utf8"

	mi "github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
)

type utf8Checker struct{}

func (utf8Checker) Check(info metainfo.Info) error {
	checkUtf8Strings := make([]string, 0, len(info.Files)+1)
	checkUtf8Strings = append(checkUtf8Strings, info.BestName())

	for _, file := range info.Files {
		checkUtf8Strings = append(checkUtf8Strings, file.DisplayPath(&info))
	}

	// The files of a v2 info. Each name is there once, however many files are in the directory.
	info.FileTree.Walk(nil, func(path []string, _ *mi.FileTree) {
		if len(path) > 0 {
			checkUtf8Strings = append(checkUtf8Strings, path[len(path)-1])
		}
	})

	for _, str := range checkUtf8Strings {
		if !utf8.ValidString(str) || strings.Contains(str, "\x00") {
			return errors.New("meta info contains an invalid utf8 string")
		}
	}

	return nil
}
