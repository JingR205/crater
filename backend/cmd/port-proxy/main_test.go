package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestForwardOnlyRegisteredServiceNames(t *testing.T) {
	const prefix = "/ingress/ports/0123456789abcdef0123456789abcdef/1111"
	hits := 0
	h := handler("jobs", transport(func(r *http.Request) (*http.Response, error) {
		hits++
		if r.URL.Host != "forward-0123456789abcdef0123456789abcdef-1111.jobs.svc.cluster.local.:80" || r.URL.RequestURI() != "/foo?q=abc" || r.Header.Get("X-Forwarded-Prefix") != prefix {
			t.Fatalf("unexpected upstream %v", r.URL)
		}
		w := httptest.NewRecorder()
		w.Header().Set("Location", "/login")
		w.WriteHeader(302)
		return w.Result(), nil
	}))
	for path, want := range map[string]int{prefix + "/foo?q=abc": 302, prefix: 308, prefix + "0x/": 404, prefix + "%2Ffoo": 404, "/ingress/ports/bad/1111/": 404, "/api": 404, prefix + "99/": 404} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want || (want == 302 && w.Header().Get("Location") != prefix+"/login") {
			t.Errorf("path %s: %d", path, w.Code)
		}
	}
	if hits != 1 {
		t.Fatal(hits)
	}
}
