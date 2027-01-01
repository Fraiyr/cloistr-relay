package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
)

// headers is what production sends the relay: the edge sets X-Real-IP to the
// address it accepted, and appends that to an X-Forwarded-For which the client
// may have started. The TCP peer is the cluster's router for everybody.
func headers(client, forged string) http.Header {
	chain := client
	if forged != "" {
		chain = forged + ", " + client
	}
	return http.Header{"X-Real-Ip": {client}, "X-Forwarded-For": {chain + ", 10.0.0.5"}}
}

func TestOpenConnectionsPerAddress(t *testing.T) {
	limit, err := NewOpenLimit(2, []string{"10.0.0.0/8", "192.0.2.77"})
	if err != nil {
		t.Fatal(err)
	}
	rl := khatru.NewRelay()
	limit.Register(rl)
	srv := httptest.NewServer(rl)
	defer srv.Close()
	dial := func(client, forged string) *websocket.Conn {
		t.Helper()
		c, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), headers(client, forged))
		if err != nil {
			if resp == nil || resp.StatusCode != http.StatusTooManyRequests {
				t.Fatalf("%s: %v", client, err)
			}
			return nil
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	// The relay counts a connection just after the client has it.
	counted := func(want int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			limit.mu.Lock()
			n := len(limit.counts)
			limit.mu.Unlock()
			if n == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%d connections counted, want %d", n, want)
			}
		}
	}

	first := dial("198.51.100.7", "")
	dial("198.51.100.7", "")
	counted(2)
	if dial("198.51.100.7", "") != nil {
		t.Error("a third connection from one address was accepted")
	}
	if dial("198.51.100.7", "203.0.113.66") != nil {
		t.Error("a forged X-Forwarded-For got around the limit")
	}
	if dial("203.0.113.66", "") == nil {
		t.Error("another client behind the same router was refused")
	}
	counted(3)
	for _, shared := range []string{"10.0.0.169", "192.0.2.77"} {
		for range 4 {
			if dial(shared, "") == nil {
				t.Errorf("%s is exempt but was refused", shared)
			}
		}
	}

	_ = first.Close()
	counted(2)
	if dial("198.51.100.7", "") == nil {
		t.Error("still refused after one was closed")
	}
	counted(3)

	dial("2001:db8:1:2::1", "")
	dial("2001:db8:1:2::2", "")
	counted(5)
	if dial("2001:db8:1:2:ffff::3", "") != nil {
		t.Error("a third connection from one IPv6 network was accepted")
	}
	if dial("2001:db8:1:3::1", "") == nil {
		t.Error("another IPv6 network was refused")
	}
}

func TestOpenLimitRefusesABadList(t *testing.T) {
	for _, bad := range []string{"10.0.0.0/99", "example.com"} {
		if _, err := NewOpenLimit(1, []string{bad}); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
