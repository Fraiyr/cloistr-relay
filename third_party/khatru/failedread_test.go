package khatru

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fasthttp/websocket"
	"github.com/nbd-wtf/go-nostr"
)

// A REQ that was refused or failed must leave nothing behind, or a client can
// fill the relay's memory with refused ones under different names.
func TestEndedReadsAreForgotten(t *testing.T) {
	rl := NewRelay()
	rl.RejectFilter = append(rl.RejectFilter, func(_ context.Context, f nostr.Filter) (bool, string) {
		return f.Kinds[0] == 1, "no"
	})
	rl.QueryEvents = append(rl.QueryEvents, func(_ context.Context, f nostr.Filter) (chan *nostr.Event, error) {
		if f.Kinds[0] == 2 {
			return nil, fmt.Errorf("boom")
		}
		ch := make(chan *nostr.Event)
		close(ch)
		return ch, nil
	})
	srv := httptest.NewServer(rl)
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ask := func(message, want string) {
		t.Helper()
		if err := conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
			t.Fatal(err)
		}
		if want == "" {
			return
		}
		if _, data, err := conn.ReadMessage(); err != nil || !strings.HasPrefix(string(data), want) {
			t.Fatalf("%s: got %s, %v", message, data, err)
		}
	}
	for i := range 50 {
		ask(fmt.Sprintf(`["REQ","refused%d",{"kinds":[1]}]`, i), `["CLOSED",`)
		ask(fmt.Sprintf(`["REQ","second refused%d",{"kinds":[3]},{"kinds":[1]}]`, i), `["CLOSED",`)
		ask(fmt.Sprintf(`["REQ","failed%d",{"kinds":[2]}]`, i), `["CLOSED",`)
		ask(fmt.Sprintf(`["REQ","closed%d",{"kinds":[3]}]`, i), `["EOSE",`)
		ask(fmt.Sprintf(`["CLOSE","closed%d"]`, i), "")
	}
	ask(`["REQ","`+strings.Repeat("é", 65)+`",{"kinds":[3]}]`, `["CLOSED",`)
	ask(`["REQ","`+strings.Repeat("é", 64)+`",{"kinds":[3]}]`, `["EOSE",`)
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	for ws, specs := range rl.clients {
		if len(ws.reads) != 1 || len(specs) != 1 || len(rl.listeners) != 1 {
			t.Errorf("%d reads, %d and %d listeners, want the one open", len(ws.reads), len(specs), len(rl.listeners))
		}
	}
}
