// Package web serves the embedded merchant dashboard and hosted checkout (one SPA).
package web

import (
	"embed"
	"net/http"
)

//go:embed index.html
var fs embed.FS

func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		b, _ := fs.ReadFile("index.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(b)
	})
}
