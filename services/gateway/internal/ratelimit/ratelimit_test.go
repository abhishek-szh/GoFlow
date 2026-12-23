package ratelimit

import (
	"net/http/httptest"
	"testing"
)

func TestAddress(t *testing.T) {
	trusted, err := ParseProxies([]string{"10.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		remote    string
		forwarded []string
		want      string
	}{
		"direct":                   {"203.0.113.7:1", nil, "203.0.113.7"},
		"direct, header is a lie":  {"203.0.113.7:1", []string{"1.1.1.1"}, "203.0.113.7"},
		"through the proxy":        {"10.0.0.1:1", []string{"203.0.113.7"}, "203.0.113.7"},
		"client invents hops":      {"10.0.0.1:1", []string{"1.1.1.1, 203.0.113.7"}, "203.0.113.7"},
		"client invents a header":  {"10.0.0.1:1", []string{"1.1.1.1", "203.0.113.7"}, "203.0.113.7"},
		"two proxies":              {"10.0.0.1:1", []string{"203.0.113.7, 10.0.0.2"}, "203.0.113.7"},
		"proxy without the header": {"10.0.0.1:1", nil, "10.0.0.1"},
		"garbage":                  {"10.0.0.1:1", []string{"nonsense"}, "10.0.0.1"},
		"IPv4 written as IPv6":     {"[::ffff:10.0.0.1]:1", []string{"203.0.113.7"}, "203.0.113.7"},
	} {
		r := httptest.NewRequest("POST", "/", nil)
		r.RemoteAddr = tt.remote
		for _, f := range tt.forwarded {
			r.Header.Add("X-Forwarded-For", f)
		}
		if got := (&Limiter{trusted: trusted}).address(r); got != tt.want {
			t.Errorf("%s: %s, want %s", name, got, tt.want)
		}
	}
	if _, err := ParseProxies([]string{"10.0.0.1"}); err == nil {
		t.Error("accepted an address without a network size")
	}
}
