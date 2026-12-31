package khatru

// Added by Cloistr. Upstream's Shutdown needs the server that its Start made,
// cuts every connection at once, and with it the events being saved.

import (
	"context"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
)

// SayGoodbye ends all connections before the process stops. New messages are no
// longer handled; events already being saved are finished and answered, and then
// each client is told that the relay is going away, after everything that waits
// for it. ctx is the time for all of it: what is left then is cut.
func (rl *Relay) SayGoodbye(ctx context.Context) {
	rl.stopping.Store(true)
	for rl.saving.Load() > 0 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}

	rl.clientsMutex.RLock()
	open := make([]*WebSocket, 0, len(rl.clients))
	for ws := range rl.clients {
		open = append(open, ws)
	}
	rl.clientsMutex.RUnlock()

	goodbye := websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting, please reconnect")
	var said sync.WaitGroup
	for _, ws := range open {
		said.Add(1)
		go func() {
			defer said.Done()
			defer ws.close()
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
