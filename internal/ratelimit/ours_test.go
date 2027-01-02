package ratelimit

import (
	"context"
	"net/http"
	"testing"
)

// An address that cannot be read is not one of ours.
func TestOurs(t *testing.T) {
	l, err := NewOpenLimit(1, []string{"10.0.0.0/8", "192.0.2.7"})
	if err != nil {
		t.Fatal(err)
	}
	for address, want := range map[string]bool{"10.1.2.3": true, "192.0.2.7": true, "::ffff:10.1.2.3": true, "192.0.2.8": false, "": false, "x": false} {
		r := &http.Request{Header: http.Header{"X-Real-Ip": {address}}, RemoteAddr: "nothing to read"}
		if got := l.ours(r); got != want {
			t.Errorf("%q: %v, want %v", address, got, want)
		}
	}
	if l.Ours(context.Background()) {
		t.Error("no connection at all counts as ours")
	}
}
