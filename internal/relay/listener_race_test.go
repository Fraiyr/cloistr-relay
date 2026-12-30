package relay

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// Reading the listeners while others come and go must not mix them up. Run with
// -race, which is what finds it.
func TestNotifyWhileListenersComeAndGo(t *testing.T) {
	rl := khatru.NewRelay()
	srv := httptest.NewServer(rl)
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var stop sync.WaitGroup
	stop.Add(1)
	go func() {
		defer stop.Done()
		for i := range 300 {
			_ = conn.WriteMessage(websocket.TextMessage, fmt.Appendf(nil, `["REQ","s%d",{"kinds":[%d]}]`, i, i%3))
			_ = conn.WriteMessage(websocket.TextMessage, fmt.Appendf(nil, `["CLOSE","s%d"]`, i-1))
		}
	}()
	go func() {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	for range 300 {
		rl.BroadcastEvent(&nostr.Event{Kind: 1, Tags: nostr.Tags{}})
		rl.GetListeningFilters()
	}
	stop.Wait()
}
