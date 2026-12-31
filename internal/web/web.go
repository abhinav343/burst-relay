// Package web holds the page the relay shows.
package web

import (
	"embed"
	"io/fs"
)

//go:embed static
var static embed.FS

// Files is the page and what it needs.
var Files = func() fs.FS {
	f, err := fs.Sub(static, "static")
	if err != nil {
		panic(err)
	}
	return f
}()
