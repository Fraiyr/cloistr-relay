package haven

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// A stranger never gets the owner's draft, stored or new, whatever they ask.
func TestPrivateEventsAreHidden(t *testing.T) {
	owner := strings.Repeat("a", 64)
	draft := &nostr.Event{ID: strings.Repeat("d", 64), Kind: 30024, PubKey: owner, Content: "draft", Tags: nostr.Tags{{"d", "x"}}}
	note := &nostr.Event{ID: strings.Repeat("e", 64), Kind: 1, PubKey: owner, Content: "note", Tags: nostr.Tags{}}
	rl := khatru.NewRelay()
	rl.QueryEvents = append(rl.QueryEvents, func(_ context.Context, f nostr.Filter) (chan *nostr.Event, error) {
		ch := make(chan *nostr.Event, 2)
		for _, evt := range []*nostr.Event{draft, note} {
			if len(f.Kinds) == 0 || f.Matches(evt) { // the store reads no kinds as all
				ch <- evt
			}
		}
		close(ch)
		return ch, nil
	})
	if RegisterHandlers(rl, &Config{Enabled: true, OwnerPubkey: owner, PrivateKinds: []int{30024}, AllowPublicOutboxRead: true}) == nil {
		t.Fatal("not registered")
	}
	srv := httptest.NewServer(rl)
	defer srv.Close()
	for _, filter := range []string{`{}`, `{"kinds":[30024]}`, `{"kinds":[30024,1]}`, `{"ids":["` + draft.ID + `"]}`, `{"authors":["` + owner + `"]}`} {
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.WriteMessage(websocket.TextMessage, []byte(`["REQ","s",`+filter+`]`)); err != nil {
			t.Fatal(err)
		}
		var got strings.Builder
		for !strings.Contains(got.String(), "EOSE") {
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, message, err := c.ReadMessage()
			if err != nil {
				t.Fatalf("%s: %v after %s", filter, err, got.String())
			}
			got.Write(message)
		}
		rl.BroadcastEvent(draft)
		_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, message, err := c.ReadMessage(); err == nil {
			got.Write(message)
		}
		if strings.Contains(got.String(), "draft") {
			t.Errorf("%s: got the draft: %s", filter, got.String())
		}
		_ = c.Close()
	}
}

func TestPrivateEventsAreNotCounted(t *testing.T) {
	owner := strings.Repeat("a", 64)
	router := NewHandler(&Config{Enabled: true, OwnerPubkey: owner, PrivateKinds: []int{30024}}).router
	for _, tc := range []struct {
		filter nostr.Filter
		want   bool
	}{
		{nostr.Filter{}, false},
		{nostr.Filter{Authors: []string{owner}}, false},
		{nostr.Filter{Kinds: []int{1, 30024}}, false},
		{nostr.Filter{Kinds: []int{1}}, true},
	} {
		if refused, msg := router.rejectPrivateCount(context.Background(), tc.filter); refused == tc.want {
			t.Errorf("%v: refused=%v %s", tc.filter, refused, msg)
		}
	}
}
