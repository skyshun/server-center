package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed all:dist
var distFS embed.FS

var fallbackIndexHTML = []byte("<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"UTF-8\"><title>Server Center</title></head><body><h1>Server Center</h1><p>Web console assets are not built yet. Run <code>pnpm --dir web run build</code> before compiling.</p></body></html>")

// DistFS returns the embedded frontend build directory rooted at dist/.
func DistFS() (fs.FS, error) {
	return fs.Sub(distFS, "dist")
}

// SPAHandler serves static frontend assets and falls back to index.html for client-side routes.
func SPAHandler() http.Handler {
	sub, err := DistFS()
	if err != nil {
		return http.NotFoundHandler()
	}
	fileServer := http.FileServer(http.FS(sub))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cleanPath := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
		if cleanPath == "" {
			cleanPath = "index.html"
		}
		if f, err := sub.Open(cleanPath); err == nil {
			info, statErr := f.Stat()
			_ = f.Close()
			if statErr == nil && !info.IsDir() {
				fileServer.ServeHTTP(w, r)
				return
			}
		}

		indexBytes, err := fs.ReadFile(sub, "index.html")
		if err != nil {
			indexBytes = fallbackIndexHTML
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(indexBytes)
	})
}
