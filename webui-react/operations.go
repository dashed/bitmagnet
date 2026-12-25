package webuireact

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"
)

// Operations are the names of what the app asks over the JSON API. Everything else it asks over GraphQL.
// Only ParseOperations makes them, so their text can go into the page as it is.
type Operations struct {
	names []string
}

var operationName = regexp.MustCompile(`^[a-zA-Z]+$`)

// ParseOperations reads a list such as "version,searchTorrents". The empty text has none. Which names there
// are, only the app knows. It says so in the browser's console if it doesn't know one.
func ParseOperations(list string) (Operations, error) {
	if list == "" {
		return Operations{}, nil
	}

	names := strings.Split(list, ",")

	for i, name := range names {
		if !operationName.MatchString(name) {
			return Operations{}, fmt.Errorf("%q in %q is not the name of an operation", name, list)
		}

		if slices.Contains(names[:i], name) {
			return Operations{}, fmt.Errorf("%q is in %q twice", name, list)
		}
	}

	return Operations{names: names}, nil
}

const (
	indexName = "index.html"
	// As it is in the page that was built.
	apiTag = `<meta name="bitmagnet-api" content="graphql" />`
)

var errNoAPITag = errors.New("the page of the React app doesn't have this once: " + apiTag)

// withOperations gives the same files, but the page names these operations.
func withOperations(fsys fs.FS, operations Operations) (fs.FS, error) {
	if len(operations.names) == 0 {
		return fsys, nil
	}

	page, err := fs.ReadFile(fsys, indexName)
	if err != nil {
		return nil, err
	}

	if bytes.Count(page, []byte(apiTag)) != 1 {
		return nil, errNoAPITag
	}

	tag := `<meta name="bitmagnet-api" content="graphql json=` + strings.Join(operations.names, ",") + `" />`

	return pageFS{FS: fsys, page: bytes.Replace(page, []byte(apiTag), []byte(tag), 1)}, nil
}

type pageFS struct {
	fs.FS
	page []byte
}

func (p pageFS) Open(name string) (fs.File, error) {
	file, err := p.FS.Open(name)
	if err != nil || name != indexName {
		return file, err
	}

	return pageFile{File: file, Reader: bytes.NewReader(p.page)}, nil
}

// pageFile has another content than the file that it stands for.
type pageFile struct {
	fs.File
	*bytes.Reader
}

func (f pageFile) Read(to []byte) (int, error) {
	return f.Reader.Read(to)
}

func (f pageFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()

	return pageInfo{FileInfo: info, size: f.Reader.Size()}, err
}

type pageInfo struct {
	fs.FileInfo
	size int64
}

func (i pageInfo) Size() int64 {
	return i.size
}
