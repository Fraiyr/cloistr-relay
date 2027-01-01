package clientip

import "testing"

func TestShort(t *testing.T) {
	for ip, want := range map[string]string{
		"203.0.113.77":          "203.0.113.0/24",
		"::ffff:203.0.113.77":   "203.0.113.0/24",
		"2001:db8:1:2:3:4:5:6":  "2001:db8:1::/48",
		"fe80::1%eth0":          "fe80::/48",
		"":                      "unknown",
		"203.0.113.77, 1.2.3.4": "unknown",
	} {
		if got := Short(ip); got != want {
			t.Errorf("%q: %s, want %s", ip, got, want)
		}
	}
}
