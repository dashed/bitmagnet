//go:build webuireact

// The Rust shell comparison sends requests to Go's actual embedded React handler.
// No listener, database or running Go process is needed.
package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"

	webuireact "github.com/bitmagnet-io/bitmagnet/webui-react"
)

type request struct {
	List   string
	Method string
	Target string
}

func observe(r request) map[string]any {
	operations, err := webuireact.ParseOperations(r.List)
	if err != nil {
		return map[string]any{"refused": true}
	}
	handler, err := webuireact.Handler(webuireact.FS, operations)
	if err != nil {
		panic(err)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(r.Method, r.Target, nil))
	header := w.Header()
	answer := map[string]any{
		"status":   w.Code,
		"location": header.Get("Location"),
		"cache":    header.Get("Cache-Control"),
		"etag":     header.Get("ETag"),
		"modified": header.Get("Last-Modified"),
	}
	if w.Code == http.StatusOK {
		answer["type"] = header.Get("Content-Type")
		answer["length"] = header.Get("Content-Length")
		answer["body"] = w.Body.String()
	}
	return answer
}

func main() {
	var requests []request
	if err := json.NewDecoder(os.Stdin).Decode(&requests); err != nil {
		panic(err)
	}
	out := json.NewEncoder(os.Stdout)
	for _, r := range requests {
		if err := out.Encode(observe(r)); err != nil {
			panic(err)
		}
	}
}
