// Package portpath defines the custom HTTP forwarding address shared by Crater and its proxy.
package portpath

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

const Root = "/ingress/ports/"
const ProxyService = "crater-port-proxy"
const ProxyPort = 18080

var idPattern = regexp.MustCompile("^[a-f0-9]{32}$")

type Route struct {
	ID   string
	Port int32
}

func (r Route) Prefix() string  { return fmt.Sprintf("%s%s/%d", Root, r.ID, r.Port) }
func (r Route) Service() string { return fmt.Sprintf("forward-%s-%d", r.ID, r.Port) }

func Parse(path string) (Route, bool) {
	tail, ok := strings.CutPrefix(path, Root)
	id, rest, slash := strings.Cut(tail, "/")
	number, _, _ := strings.Cut(rest, "/")
	n, err := strconv.ParseUint(number, 10, 16)
	if !ok || !slash || !idPattern.MatchString(id) || err != nil || n == 0 || strconv.FormatUint(n, 10) != number {
		return Route{}, false
	}
	return Route{id, int32(n)}, true
}
