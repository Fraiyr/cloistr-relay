package logging

import (
	"strings"
	"testing"
)

func TestMask(t *testing.T) {
	hex := strings.Repeat("0123456789abcdef", 4)
	for in, want := range map[string]string{
		"2027/01/01 12:34:56 main.go:12: ready on :3334, 12 kinds (took 1.5s)": "2027/01/01 12:34:56 main.go:12: ready on :3334, 12 kinds (took 1.5s)",
		"from " + hex + " (kind 1)":                                              "from 01234567... (kind 1)",
		`{"event_id":"` + hex + `","ts":"2027-01-01T05:14:24.123Z"}`:             `{"event_id":"01234567...","ts":"2027-01-01T05:14:24.123Z"}`,
		"30078:" + hex + ":d":                                                    "30078:01234567...:d",
		"npub1qqqqqqqqqqqqqqqqqq and nsec1qqqqqqqqqq":                            "npub1qqq... and <secret>",
		"close from 203.0.113.77: bad":                                           "close from 203.0.113.0/24: bad",
		"dial tcp 203.0.113.77:5432: refused":                                    "dial tcp 203.0.113.0/24:5432: refused",
		"from 2001:db8:1:2::7 twice, 203.0.113.0/24, 127.0.0.1:1":                "from 2001:db8:1::/48 twice, 203.0.113.0/24, 127.0.0.1:1",
		`parse "postgres://u:SEC/RET@h:5432/d": invalid port ":SEC" after host`:  `parse "***": invalid port "***" after host`,
		`{"error":"parse \"redis://:SEC#x\": invalid port \":SEC\" after host"}`: `{"error":"parse \"***\": invalid port \"***\" after host"}`,
		"cannot reach redis://:SECRET@cache:6379/0 now":                          "cannot reach redis://... now",
		"Authorization: Nostr eyJraW5kIjoyNzIzNX0= refused":                      "Authorization: Nostr <secret> refused",
		"nostr relay ready":                                                      "nostr relay ready",
		"mail to ann.b+c@example.org failed":                                     "mail to <address> failed",
	} {
		if got := Mask(in); got != want {
			t.Errorf("%s\n got %s\nwant %s", in, got, want)
		}
	}
	// A stack trace stays readable: many lines are kept, one endless line is not.
	if trace := strings.Repeat("	main.go:12 +0x1d\n", 300); Mask(trace) != trace {
		t.Error("a stack trace was cut")
	}
	for _, long := range []string{strings.Repeat("ä ", 10_000), strings.Repeat("ä\n", 10_000)} {
		if got := Mask(long); len(got) > longestEntry+4 {
			t.Errorf("%d bytes of %d", len(got), len(long))
		}
	}
}

func TestShortAddress(t *testing.T) {
	for ip, want := range map[string]string{
		"203.0.113.77":          "203.0.113.0/24",
		"::ffff:203.0.113.77":   "203.0.113.0/24",
		"2001:db8:1:2:3:4:5:6":  "2001:db8:1::/48",
		"fe80::1%eth0":          "fe80::/48",
		"":                      "unknown",
		"203.0.113.77, 1.2.3.4": "unknown",
	} {
		if got := ShortAddress(ip); got != want {
			t.Errorf("%q: %s, want %s", ip, got, want)
		}
	}
}
