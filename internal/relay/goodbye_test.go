package relay

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// An event being saved when the relay stops is saved and answered, and then the
// client is told to go. One that does not read cannot hold up the stop.
func TestGoodbye(t *testing.T) {
	saving, save := make(chan struct{}), make(chan struct{})
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.WriteWait = time.Hour
		rl.StoreEvent = append(rl.StoreEvent, func(context.Context, *nostr.Event) error {
			close(saving)
			<-save
			return nil
		})
	})
	stuck, c := dial(), dial()
	slowReader(t, rl, stuck)
	for range 60 {
		rl.BroadcastEvent(&nostr.Event{Kind: 1, Content: strings.Repeat("x", 100_000), Tags: nostr.Tags{}})
	}
	evt := nostr.Event{Kind: 2, CreatedAt: 1000, Tags: nostr.Tags{}}
	if err := evt.Sign(nostr.GeneratePrivateKey()); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteJSON(nostr.EventEnvelope{Event: evt}); err != nil {
		t.Fatal(err)
	}
	<-saving

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() { rl.SayGoodbye(ctx); close(stopped) }()
	time.Sleep(100 * time.Millisecond)
	if err := c.WriteMessage(websocket.TextMessage, []byte(`["REQ","late",{"kinds":[1]}]`)); err != nil {
		t.Errorf("cut off while its event was being saved: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	close(save)

	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, got, err := c.ReadMessage(); err != nil || !strings.HasPrefix(string(got), `["OK","`+evt.ID+`",true`) {
		t.Errorf("the event was answered with %s %v", got, err)
	}
	var closed *websocket.CloseError
	if _, got, err := c.ReadMessage(); !errors.As(err, &closed) || closed.Code != websocket.CloseGoingAway {
		t.Errorf("no goodbye: %s %v", got, err)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("still not stopped")
	}
}
