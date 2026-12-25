package untrusted_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allowed is what our code may use of the packages that can decode. None of these names decodes anything.
var allowed = map[string][]string{
	"github.com/anacrolix/torrent/bencode":  {"Bytes", "Marshal", "Marshaler", "Unmarshaler"},
	"github.com/anacrolix/torrent/metainfo": {"FileInfo", "FileTree", "HashBytes", "Info"},
}

// Nothing else than this package may give bytes to the decoder: these have been through Check here.
func TestNothingElseDecodes(t *testing.T) {
	t.Parallel()

	const root = "../.."

	files := 0

	require.NoError(t, filepath.WalkDir(root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || name == filepath.Join(root, "protocol", "untrusted", "values.go") ||
			!strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return err
		}

		files++

		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}

		for _, use := range otherUses(file) {
			assert.Fail(t, "untrusted.Unmarshal is for this", "%s uses %s", name, use)
		}

		return nil
	}))
	assert.Greater(t, files, 100)
}

func TestOtherUses(t *testing.T) {
	t.Parallel()

	for source, want := range map[string][]string{
		`import "github.com/anacrolix/torrent/bencode"; var _ = bencode.Marshal`:         nil,
		`import "github.com/anacrolix/torrent/bencode"; var _ = bencode.Unmarshal`:       {"bencode.Unmarshal"},
		`import "github.com/anacrolix/torrent/bencode"; var _ = bencode.NewDecoder(nil)`: {"bencode.NewDecoder"},
		`import b "github.com/anacrolix/torrent/bencode"; var _ = b.Unmarshal`:           {"b.Unmarshal"},
		`import . "github.com/anacrolix/torrent/bencode"; var _ = Unmarshal`:             {"import of all names"},
		`import mi "github.com/anacrolix/torrent/metainfo"; var _ = mi.LoadFromFile`:     {"mi.LoadFromFile"},
		`import "encoding/json"; var _ = json.Unmarshal`:                                 nil,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "", "package p; "+source, parser.SkipObjectResolution)
		require.NoError(t, err)
		assert.Equal(t, want, otherUses(file), source)
	}
}

// otherUses returns what the file uses of the packages in allowed without being allowed to.
func otherUses(file *ast.File) (uses []string) {
	packages := map[string][]string{}

	for _, spec := range file.Imports {
		imported, _ := strconv.Unquote(spec.Path.Value)

		names, ok := allowed[imported]
		if !ok {
			continue
		}

		switch {
		case spec.Name == nil:
			packages[path.Base(imported)] = names
		case spec.Name.Name == ".":
			uses = append(uses, "import of all names")
		default:
			packages[spec.Name.Name] = names
		}
	}

	ast.Inspect(file, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok {
			if x, ok := selector.X.(*ast.Ident); ok {
				if names, ok := packages[x.Name]; ok && !slices.Contains(names, selector.Sel.Name) {
					uses = append(uses, x.Name+"."+selector.Sel.Name)
				}
			}
		}

		return true
	})

	return uses
}
