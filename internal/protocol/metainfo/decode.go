package metainfo

import (
	"bytes"
	"errors"

	mi "github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
)

var (
	errNoLength   = errors.New("the entry of a file has no length")
	errNoPath     = errors.New("the entry of a file has no path")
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

// infoCost returns the cost of an info. It ends at the first file without a length or a path, and as soon as
// the cost is too high for the size.
func infoCost(info untrusted.Value) (int, error) {
	m := &meter{limit: freeCost + maxCostPerByte*info.Size()}
	if err := m.add(2 * info.Size()); err != nil {
		return 0, err
	}

	err := info.Pairs(func(key []byte, value untrusted.Value) error {
		switch string(key) {
		case "files":
			return value.Items(m.addFile)
		case "file tree":
			return m.addTree(value, 0, 0)
		default:
			return nil
		}
	})

	return m.cost, err
}

func (m *meter) addFile(file untrusted.Value) error {
	hasLength, hasPath := false, false

	var attr []byte

	err := file.Pairs(func(key []byte, value untrusted.Value) error {
		switch string(key) {
		case keyLength:
			hasLength = true
		case "attr":
			// If it is no string, it says nothing.
			attr, _ = value.Text()
		case "path", "path.utf-8":
			return value.Items(func(part untrusted.Value) error {
				hasPath = true
				return m.add(pathPartCost + pathTextCost*part.Size())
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
func (m *meter) addTree(tree untrusted.Value, parts, text int) error {
	// An empty directory would count as a file.
	if tree.Size() == len("de") {
		return errNoLength
	}

	isDir := false

	return tree.Pairs(func(key []byte, value untrusted.Value) error {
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

		if err := value.Pairs(func(key []byte, value untrusted.Value) error {
			switch string(key) {
			case keyLength:
				hasLength = true
			case "pieces root":
				if root, err := value.Text(); err != nil || len(root) != 0 && len(root) != 32 {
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
func decodeInfo(data untrusted.Value) (info Info, err error) {
	err = data.Pairs(func(key []byte, value untrusted.Value) (err error) {
		switch string(key) {
		case "piece length":
			return value.Unmarshal(&info.PieceLength)
		case "pieces":
			return value.Unmarshal(&info.Pieces)
		case "name":
			return value.Unmarshal(&info.Name)
		case "name.utf-8":
			return value.Unmarshal(&info.NameUtf8)
		case keyLength:
			return value.Unmarshal(&info.Length)
		case "private":
			return value.Unmarshal(&info.Private)
		case "source":
			return value.Unmarshal(&info.Source)
		case "meta version":
			return value.Unmarshal(&info.MetaVersion)
		case "files":
			info.Files, err = decodeList(value, decodeFile)
		case "file tree":
			info.FileTree, err = decodeTree(value)
		}

		return err
	})

	return info, err
}

func decodeFile(value untrusted.Value) (file mi.FileInfo, err error) {
	err = value.Pairs(func(key []byte, value untrusted.Value) (err error) {
		switch string(key) {
		case keyLength:
			err = value.Unmarshal(&file.Length)
		case "path":
			file.Path, err = decodeList(value, decodeString)
		case "path.utf-8":
			file.PathUtf8, err = decodeList(value, decodeString)
		}

		return err
	})

	return file, err
}

func decodeString(value untrusted.Value) (string, error) {
	text, err := value.Text()
	return string(text), err
}

// decodeList counts the values first, so that the list has the right size from the beginning.
func decodeList[T any](list untrusted.Value, decode func(untrusted.Value) (T, error)) ([]T, error) {
	count := 0

	if err := list.Items(func(untrusted.Value) error {
		count++
		return nil
	}); err != nil {
		return nil, err
	}

	values := make([]T, 0, count)
	err := list.Items(func(item untrusted.Value) error {
		value, err := decode(item)
		values = append(values, value)

		return err
	})

	return values, err
}

func decodeTree(value untrusted.Value) (tree mi.FileTree, err error) {
	names := 0

	if err := value.Pairs(func(key []byte, _ untrusted.Value) error {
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

	err = value.Pairs(func(key []byte, value untrusted.Value) error {
		if len(key) == 0 {
			return value.Pairs(func(key []byte, value untrusted.Value) error {
				switch string(key) {
				case keyLength:
					return value.Unmarshal(&tree.File.Length)
				case "pieces root":
					return value.Unmarshal(&tree.File.PiecesRoot)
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
