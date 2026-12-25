package metainfo

import (
	"bytes"
	"errors"

	"github.com/anacrolix/torrent/bencode"
	mi "github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
)

var (
	errNoLength   = errors.New("the entry of a file has no length")
	errNoPath     = errors.New("the entry of a file has no path")
	errTrailing   = errors.New("something follows the info")
	ErrTooLarge   = errors.New("info needs far more room in memory than it has bytes")
	errPiecesRoot = errors.New("info has a pieces root of the wrong size")
)

// The cost of an info is about how much memory it takes at most, from the time when it is decoded until it
// is saved. A file has its entry in the info, a row to save, and an entry in the list that is saved with
// the torrent. Its path is there in parts, as a text in the row and in that list, and once more in lower
// case.
const (
	fileCost     = 700
	pathPartCost = 32
	pathTextCost = 3
	dirCost      = 1024

	// maxCostPerByte and freeCost limit the cost by the size of the info. The files of real torrents have
	// over 40 bytes each, which is 20 for each byte. In a file tree the names of the directories are there
	// once and count for each of their files, but the entry of a file that is not empty has over 80 bytes.
	maxCostPerByte = 48
	freeCost       = 4 * 1024 * 1024
)

const keyLength = "length"

// meter adds up the cost of an info before anything of it is decoded, and finds files that are not valid.
type meter struct {
	cost, limit int
}

func (m *meter) add(cost int) error {
	if m.cost += cost; m.cost > m.limit {
		return ErrTooLarge
	}

	return nil
}

// infoCost returns the cost of an info that has been through untrusted.Check. It ends at the first file
// without a length or a path, and as soon as the cost is too high for the size.
func infoCost(info []byte) (int, error) {
	m := &meter{limit: freeCost + maxCostPerByte*len(info)}
	if err := m.add(2 * len(info)); err != nil {
		return 0, err
	}

	err := untrusted.Pairs(info, func(key, value []byte) error {
		switch string(key) {
		case "files":
			return untrusted.Items(value, m.addFile)
		case "file tree":
			return m.addTree(value, 0, 0)
		default:
			return nil
		}
	})

	return m.cost, err
}

func (m *meter) addFile(file []byte) error {
	hasLength, hasPath := false, false

	var attr []byte

	err := untrusted.Pairs(file, func(key, value []byte) error {
		switch string(key) {
		case keyLength:
			hasLength = true
		case "attr":
			attr = value
		case "path", "path.utf-8":
			return untrusted.Items(value, func(part []byte) error {
				hasPath = true
				return m.add(pathPartCost + pathTextCost*len(part))
			})
		}

		return nil
	})
	if err != nil {
		return err
	}

	// BEP 47 lets out the length of a link, and the path of what only fills up a piece.
	if !hasLength && !bytes.ContainsRune(attr, 'l') {
		return errNoLength
	}

	if !hasPath && !bytes.ContainsRune(attr, 'p') {
		return errNoPath
	}

	return m.add(fileCost)
}

// addTree calls itself for each directory. Check has made sure that these are not too deep.
func (m *meter) addTree(tree []byte, parts, text int) error {
	// An empty directory would count as a file.
	if len(tree) == len("de") {
		return errNoLength
	}

	isDir := false

	return untrusted.Pairs(tree, func(key, value []byte) error {
		if len(key) > 0 {
			if !isDir {
				isDir = true

				if err := m.add(dirCost); err != nil {
					return err
				}
			}

			return m.addTree(value, parts+1, text+len(key)+1)
		}

		hasLength := false

		if err := untrusted.Pairs(value, func(key, value []byte) error {
			switch string(key) {
			case keyLength:
				hasLength = true
			case "pieces root":
				if root, err := untrusted.String(value); err != nil || len(root) != 0 && len(root) != 32 {
					return errPiecesRoot
				}
			}

			return nil
		}); err != nil {
			return err
		}

		if !hasLength {
			return errNoLength
		}

		return m.add(fileCost + pathPartCost*parts + pathTextCost*text)
	})
}

// decodeInfo decodes what we read of an info for which infoCost has returned no error.
func decodeInfo(data []byte) (info Info, err error) {
	err = untrusted.Pairs(data, func(key, value []byte) (err error) {
		switch string(key) {
		case "piece length":
			return bencode.Unmarshal(value, &info.PieceLength)
		case "pieces":
			return bencode.Unmarshal(value, &info.Pieces)
		case "name":
			return bencode.Unmarshal(value, &info.Name)
		case "name.utf-8":
			return bencode.Unmarshal(value, &info.NameUtf8)
		case keyLength:
			return bencode.Unmarshal(value, &info.Length)
		case "private":
			return bencode.Unmarshal(value, &info.Private)
		case "source":
			return bencode.Unmarshal(value, &info.Source)
		case "meta version":
			return bencode.Unmarshal(value, &info.MetaVersion)
		case "files":
			info.Files, err = decodeList(value, decodeFile)
		case "file tree":
			info.FileTree, err = decodeTree(value)
		}

		return err
	})

	return info, err
}

func decodeFile(value []byte) (file mi.FileInfo, err error) {
	err = untrusted.Pairs(value, func(key, value []byte) (err error) {
		switch string(key) {
		case keyLength:
			err = bencode.Unmarshal(value, &file.Length)
		case "path":
			file.Path, err = decodeList(value, decodeString)
		case "path.utf-8":
			file.PathUtf8, err = decodeList(value, decodeString)
		}

		return err
	})

	return file, err
}

func decodeString(value []byte) (string, error) {
	text, err := untrusted.String(value)
	return string(text), err
}

// decodeList counts the values first, so that the list has the right size from the beginning.
func decodeList[T any](list []byte, decode func([]byte) (T, error)) ([]T, error) {
	count := 0

	if err := untrusted.Items(list, func([]byte) error {
		count++
		return nil
	}); err != nil {
		return nil, err
	}

	values := make([]T, 0, count)
	err := untrusted.Items(list, func(item []byte) error {
		value, err := decode(item)
		values = append(values, value)

		return err
	})

	return values, err
}

func decodeTree(value []byte) (tree mi.FileTree, err error) {
	names := 0

	if err := untrusted.Pairs(value, func(key, _ []byte) error {
		if len(key) > 0 {
			names++
		}

		return nil
	}); err != nil {
		return tree, err
	}

	if names > 0 {
		tree.Dir = make(map[string]mi.FileTree, names)
	}

	err = untrusted.Pairs(value, func(key, value []byte) error {
		if len(key) == 0 {
			return untrusted.Pairs(value, func(key, value []byte) error {
				switch string(key) {
				case keyLength:
					return bencode.Unmarshal(value, &tree.File.Length)
				case "pieces root":
					return bencode.Unmarshal(value, &tree.File.PiecesRoot)
				default:
					return nil
				}
			})
		}

		sub, err := decodeTree(value)

		tree.Dir[string(key)] = sub

		return err
	})

	return tree, err
}
