// A single proxy for registered HTTP ports. It has no Kubernetes API credentials.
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

	"github.com/raids-lab/crater/pkg/portpath"
)

func handler(namespace string, transport http.RoundTripper) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		route, ok := portpath.Parse(path)
		if !ok || r.Method == http.MethodConnect {
			http.NotFound(w, r)
			return
		}
		prefix := route.Prefix()
		if path == prefix {
			u := url.URL{Path: prefix + "/", RawQuery: r.URL.RawQuery}
			http.Redirect(w, r, u.String(), http.StatusPermanentRedirect)
			return
		}
		// Each registration has its own Service on port 80. Never dial a host or TCP port supplied by the caller.
		target := &url.URL{Scheme: "http", Host: route.Service() + "." + namespace + ".svc.cluster.local.:80"}
		proxy := &httputil.ReverseProxy{Transport: transport, Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header.Set("X-Forwarded-Proto", "https")
			p.Out.Header.Set("X-Forwarded-Prefix", prefix)
		}, ModifyResponse: func(resp *http.Response) error {
			loc := resp.Header.Get("Location")
			if strings.HasPrefix(loc, "/") && !strings.HasPrefix(loc, "//") && !strings.HasPrefix(loc, prefix+"/") {
				resp.Header.Set("Location", prefix+loc)
			}
			return nil
		}, ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Service unavailable", http.StatusBadGateway)
		}}
		http.StripPrefix(prefix, proxy).ServeHTTP(w, r)
	})
}

func main() {
	ns := os.Getenv("POD_NAMESPACE")
	if !regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$").MatchString(ns) {
		log.Fatal("missing namespace")
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableKeepAlives = true
	t.ResponseHeaderTimeout = 5 * time.Minute
	s := http.Server{Addr: ":18080", Handler: handler(ns, t), ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 5 * time.Minute}
	// A separate listener handles the fallback Ingress without resolving any Service.
	missing := http.Server{Addr: ":18081", Handler: http.NotFoundHandler(), ReadHeaderTimeout: 15 * time.Second}
	go func() { log.Fatal(missing.ListenAndServe()) }()
	log.Fatal(s.ListenAndServe())
}
