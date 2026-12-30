// Command webide-proxy serves one editor in the same Pod. No request can select a different target.
package main

import (
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

func handler(job string, target *url.URL) http.Handler {
	prefix := "/ingress/" + job
	proxy := &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) {
		p.SetURL(target)
		p.Out.Host = p.In.Host
		p.Out.Header.Set("X-Forwarded-Proto", "https")
	}}
	editor := http.StripPrefix(prefix, proxy)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == prefix {
			u := url.URL{Path: prefix + "/", RawQuery: r.URL.RawQuery}
			http.Redirect(w, r, u.String(), http.StatusPermanentRedirect)
			return
		}
		if !strings.HasPrefix(path, prefix+"/") {
			http.NotFound(w, r)
			return
		}
		editor.ServeHTTP(w, r)
	})
}

func main() {
	if len(os.Args) != 2 || !regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$").MatchString(os.Args[1]) {
		log.Fatal("expected a job label")
	}
	target := &url.URL{Scheme: "http", Host: "127.0.0.1:18888"}
	server := http.Server{Addr: ":8888", Handler: handler(os.Args[1], target), ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 5 * time.Minute}
	log.Fatal(server.ListenAndServe())
}
