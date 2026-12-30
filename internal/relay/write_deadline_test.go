package relay

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// writeDeadlineRelay serves a relay that stores nothing, and dial opens a
// connection to it with a small receive buffer.
func writeDeadlineRelay(t *testing.T, setup ...func(*khatru.Relay)) (rl *khatru.Relay, dial func() *websocket.Conn) {
	t.Helper()
	rl = khatru.NewRelay()
	if rl.WriteWait != 5*time.Second {
		t.Errorf("WriteWait is %v, want 5s", rl.WriteWait)
	}
	rl.WriteWait = 300 * time.Millisecond // to keep the test short
	rl.StoreEvent = append(rl.StoreEvent, func(context.Context, *nostr.Event) error { return nil })
	for _, s := range setup {
		s(rl)
	}
	srv := httptest.NewServer(rl)
	t.Cleanup(srv.Close)
	dialer := websocket.Dialer{NetDial: func(network, addr string) (net.Conn, error) {
		c, err := net.Dial(network, addr)
		if err == nil {
			_ = c.(*net.TCPConn).SetReadBuffer(4096)
		}
		return c, err
	}}
	return rl, func() *websocket.Conn {
		c, _, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
}

func waitForListeners(t *testing.T, rl *khatru.Relay, want int) {
	t.Helper()
	for range 500 {
		if len(rl.GetListeningFilters()) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%d listeners, want %d", len(rl.GetListeningFilters()), want)
}

// slowReader subscribes to everything and then never reads. It keeps sending
// pongs, so the read deadline alone does not end it.
func slowReader(t *testing.T, rl *khatru.Relay, c *websocket.Conn) {
	t.Helper()
	if err := c.WriteMessage(websocket.TextMessage, []byte(`["REQ","s",{"kinds":[1]}]`)); err != nil {
		t.Fatal(err)
	}
	waitForListeners(t, rl, 1)
	go func() {
		for c.WriteMessage(websocket.PongMessage, nil) == nil {
			time.Sleep(100 * time.Millisecond)
		}
	}()
}

func TestBroadcastDoesNotWaitForASlowReader(t *testing.T) {
	rl, dial := writeDeadlineRelay(t)
	slowReader(t, rl, dial())
	evt := &nostr.Event{Kind: 1, Content: strings.Repeat("x", 200_000), Tags: nostr.Tags{}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			rl.BroadcastEvent(evt)
		}
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("still sending after 20 s")
	}
	waitForListeners(t, rl, 0) // its connection was closed
}

func TestPublishIsAnsweredDespiteASlowReader(t *testing.T) {
	rl, dial := writeDeadlineRelay(t)
	other := dial()
	slowReader(t, rl, dial())
	sk := nostr.GeneratePrivateKey()
	for i := range 200 {
		evt := nostr.Event{Kind: 1, CreatedAt: nostr.Timestamp(1000 + i), Content: strings.Repeat("x", 100_000), Tags: nostr.Tags{}}
		if err := evt.Sign(sk); err != nil {
			t.Fatal(err)
		}
		if err := other.WriteJSON(nostr.EventEnvelope{Event: evt}); err != nil {
			t.Fatal(err)
		}
		_ = other.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, answer, err := other.ReadMessage(); err != nil || !strings.HasPrefix(string(answer), `["OK"`) {
			t.Fatalf("publish %d: %s %v", i, answer, err)
		}
	}
	waitForListeners(t, rl, 0)
}
