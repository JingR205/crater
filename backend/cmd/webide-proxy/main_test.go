package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestJobPath(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Received", r.RequestURI)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := handler("a", target)
	for _, c := range []struct {
		path     string
		code     int
		received string
	}{
		{"/ingress/a/", 200, "/"},
		{"/ingress/a/login?to=one%20two", 200, "/login?to=one%20two"},
		{"/ingress/a/static/file%2Fname", 200, "/static/file%2Fname"},
		{"/ingress/a", 308, ""},
		{"/ingress/ab/login", 404, ""},
		{"/ingress/b/login", 404, ""},
		{"/api", 404, ""},
	} {
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, httptest.NewRequest("GET", c.path, nil))
		if w.Code != c.code || w.Header().Get("X-Received") != c.received {
			t.Errorf("%s: %d %q", c.path, w.Code, w.Header().Get("X-Received"))
		}
	}
}
