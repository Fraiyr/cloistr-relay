package khatru

// Added by Cloistr. Upstream's Shutdown needs the server that its Start made,
// cuts every connection at once, and with it the events being saved.

import (
	"context"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
)

// SayGoodbye ends all connections before the process stops, one after the other
// over GoodbyeSpread. Until its turn a connection goes on as before. Then its new
// messages are no longer handled; events already being saved are finished and
// answered, and the client is told that the relay is going away, after everything
// that waits for it. ctx is the time for all of it: what is left then is cut.
func (rl *Relay) SayGoodbye(ctx context.Context) {
	rl.stopping.Store(true) // no new connections

	rl.clientsMutex.RLock()
	open := make([]*WebSocket, 0, len(rl.clients))
	for ws := range rl.clients {
		open = append(open, ws)
	}
	rl.clientsMutex.RUnlock()

	goodbye := websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting, please reconnect")
	var said sync.WaitGroup
	for i, ws := range open {
		said.Add(1)
		// Spread out, or all of them connect to the next pod in one moment.
		wait := rl.GoodbyeSpread * time.Duration(i) / time.Duration(len(open))
		go func() {
			defer said.Done()
			defer ws.close()
			select {
			case <-time.After(wait):
			case <-ws.Context.Done():
				return
			case <-ctx.Done():
				return
			}
			ws.stopping.Store(true)
			for ws.saving.Load() > 0 && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
			select {
			case ws.answers <- outgoing{kind: websocket.CloseMessage, raw: goodbye}:
			case <-ws.Context.Done():
				return
			case <-ctx.Done():
				return
			}
			select {
			case <-ws.Context.Done(): // the writer closes after a goodbye
			case <-ctx.Done():
			}
		}()
	}
	said.Wait()
}
