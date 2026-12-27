package queue_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	repository = "../.."
	inventory  = "docs/dev/rust-rewrite/torrent-writers.md"
)

// The name of a method says nothing about the table, and nothing about whether it is a table at all. So this
// takes each call of such a method for a write, in every file, and the inventory says what it is.
var writeMethods = map[string]bool{
	"Create": true, "CreateInBatches": true, "FirstOrCreate": true, "Save": true,
	"Update": true, "Updates": true, "UpdateSimple": true, "UpdateColumn": true, "UpdateColumns": true,
	"UpdateColumnSimple": true, "Delete": true,
	"Exec": true, "ExecContext": true, "CopyFrom": true, "SendBatch": true, "Queue": true,
}

var (
	// Any other method can run such a text too, and it can stand far from there.
	writeSQL = regexp.MustCompile(`(?i)\b(insert\s+into|update|delete\s+from|merge\s+into|truncate(\s+table)?|copy)\s+` +
		`(only\s+)?(public\.)?"?(torrent|content|queue_jobs|bloom_filters)`)
	// What a migration changes of the tables that a job reads.
	changeSQL = regexp.MustCompile(`(?i)\b(insert\s+into|update|merge\s+into|copy)\s+(only\s+)?(public\.)?` +
		`"?(torrents|torrent_hints|torrents_torrent_sources)\b`)
	comment        = regexp.MustCompile(`(?m)--.*$`)
	inventoryEntry = regexp.MustCompile("(?m)^\\| `([^`]+\\.(?:go|sql))` +\\| +(\\d+) +\\| ")
)

// writesIn counts what in a Go file may write to the database: calls by their name, and texts in SQL.
func writesIn(t *testing.T, name string, source []byte) int {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), name, source, parser.SkipObjectResolution)
	require.NoError(t, err)

	writes := 0

	ast.Inspect(file, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.BasicLit:
			if node.Kind != token.STRING {
				break
			}

			// Without its quotes, and with `\"` and `\n` as what they stand for.
			text, err := strconv.Unquote(node.Value)
			require.NoError(t, err)

			if writeSQL.MatchString(text) {
				writes++
			}
		case *ast.CallExpr:
			method, ok := node.Fun.(*ast.SelectorExpr)
			if !ok || !writeMethods[method.Sel.Name] {
				break
			}

			// os.Create makes a file.
			if of, ok := method.X.(*ast.Ident); !ok || of.Name != "os" {
				writes++
			}
		}

		return true
	})

	return writes
}

func TestTheFinderSeesEachWayToWrite(t *testing.T) {
	t.Parallel()

	for code, writes := range map[string]int{
		`tx.Torrent.WithContext(ctx).Create(torrents)`:                           1,
		`dao.Torrent.UnderlyingDB().Clauses(conflict).CreateInBatches(all, 100)`: 1,
		`db.Table(name).Where("info_hash = ?", hash).Update("files_data", nil)`:  1,
		`db.Exec(text)`: 1,
		`db.Exec("UPDATE torrents SET name = ''")`:                             2,
		"db.Raw(`\n  insert into\n    public.torrents values (1)`).Scan(&row)": 1,
		`db.Raw("DELETE FROM\ntorrents RETURNING name").Scan(&row)`:            1,
		`builder.WriteString("DELETE FROM \"torrent_hints\"")`:                 1,
		`db.Raw("SELECT update_torrents FROM torrents").Scan(&row)`:            0,
		`os.Create(path)`:                    0,
		`tx.Torrent.WithContext(ctx).Find()`: 0,
	} {
		assert.Equal(t, writes, writesIn(t, "a.go", []byte("package a\n\nfunc a() {\n"+code+"\n}\n")), code)
	}
}

func TestEachPlaceThatWritesIsInTheInventory(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join(repository, inventory))
	require.NoError(t, err)

	listed := map[string]int{}

	for _, entry := range inventoryEntry.FindAllStringSubmatch(string(page), -1) {
		writes, err := strconv.Atoi(entry[2])
		require.NoError(t, err)
		require.NotContains(t, listed, entry[1], "it stands there twice")

		listed[entry[1]] = writes
	}

	found := map[string]int{}

	for _, folder := range []string{"internal", "cmd", "main.go"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(repository, folder), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") ||
				strings.HasSuffix(path, "_test.go") || strings.HasSuffix(path, ".gen.go") {
				return err
			}

			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}

			name, err := filepath.Rel(repository, path)
			if writes := writesIn(t, name, source); writes > 0 {
				found[filepath.ToSlash(name)] = writes
			}

			return err
		}))
	}

	migrations, err := filepath.Glob(filepath.Join(repository, "migrations", "*.sql"))
	require.NoError(t, err)
	require.NotEmpty(t, migrations)

	for _, path := range migrations {
		source, err := os.ReadFile(path)
		require.NoError(t, err)

		if changes := changeSQL.FindAll(comment.ReplaceAll(source, nil), -1); len(changes) > 0 {
			found["migrations/"+filepath.Base(path)] = len(changes)
		}
	}

	assert.Equal(t, listed, found, "say in %s what the new place changes, and who asks for the job", inventory)
}
