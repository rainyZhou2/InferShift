package transport

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

func WithConsole(handler http.Handler, root string) (http.Handler, error) {
	if _, err := os.Stat(filepath.Join(root, "index.html")); err != nil {
		return nil, err
	}
	files := http.FileServer(http.Dir(root))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
		if r.URL.Path == "/" || strings.HasPrefix(r.URL.Path, "/assets/") && !strings.Contains(r.URL.Path, "..") && !strings.HasSuffix(r.URL.Path, "/") {
			if r.URL.Path == "/" {
				w.Header().Set("Cache-Control", "no-store")
			}
			files.ServeHTTP(w, r)
			return
		}
		handler.ServeHTTP(w, r)
	}), nil
}
