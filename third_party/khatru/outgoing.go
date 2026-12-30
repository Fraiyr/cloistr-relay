package khatru

// Added by Cloistr; not in upstream khatru v0.19.1, where whoever has something
// to say to a client writes to its connection and waits. A client that does not
// read then holds up everyone it shares events with.
//
// Here one goroutine per connection writes, from two queues. What a client asked
// for (answers, stored events) waits for room in the first: that slows down only
// the client's own request. Live events never wait: a client whose second queue
// is full is not keeping up, and is closed. Two queues, because a large answer
// may fill the first for a slow but healthy client.

import (
	"errors"
	"net"
	"time"

	"github.com/fasthttp/websocket"
)

const (
	maxAnswersWaiting = 16
	// An event waits here as a reference, shared by all connections it goes to.
	maxLiveWaiting = 1024
)

var errConnectionClosed = errors.New("connection closed")

// outgoing is a message for a client: JSON, or raw if json is nil.
type outgoing struct {
	json any
	kind int
	raw  []byte
}

// WriteJSON queues v for the client, waiting for room. An error means that the
// connection is closed; nil does not mean that v has been written.
func (ws *WebSocket) WriteJSON(v any) error { return ws.answer(outgoing{json: v}) }

// WriteMessage is WriteJSON for a message that is ready to send.
func (ws *WebSocket) WriteMessage(kind int, raw []byte) error {
	return ws.answer(outgoing{kind: kind, raw: raw})
}

func (ws *WebSocket) answer(m outgoing) error {
	if ws.Context.Err() != nil {
		return errConnectionClosed
	}
	select {
	case ws.answers <- m:
		return nil
	case <-ws.Context.Done():
		return errConnectionClosed
	}
}

// writeLive queues a live event. It never waits: false means that the client
// did not keep up and its connection is being closed, or was closed before.
func (ws *WebSocket) writeLive(v any) bool {
	if ws.Context.Err() != nil {
		return false
	}
	select {
	case ws.live <- outgoing{json: v}:
		return true
	default:
		ws.drop(DroppedBehind)
		return false
	}
}

// writeQueued writes what is queued until the connection closes. It is the only
// writer of ordinary messages.
func (ws *WebSocket) writeQueued() {
	defer ws.close()
	for {
		var m outgoing
		select {
		case <-ws.Context.Done():
			return
		case m = <-ws.answers:
		case m = <-ws.live:
		}
		if err := ws.conn.SetWriteDeadline(time.Now().Add(ws.writeWait)); err != nil {
			return
		}
		var err error
		if m.json != nil {
			err = ws.conn.WriteJSON(m.json)
		} else {
			err = ws.conn.WriteMessage(m.kind, m.raw)
		}
		if err != nil {
			// Part of the message may be out, so nothing can follow it.
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				ws.drop(DroppedTimeout)
			} else {
				ws.drop(DroppedError)
			}
			return
		}
		if m.kind == websocket.CloseMessage {
			return
		}
	}
}

// Why the relay closed a connection it could not write to, for OnClientDropped.
const (
	DroppedTimeout = "timeout" // a write took longer than WriteWait
	DroppedError   = "error"   // a write failed at once: mostly a client that has just gone
	DroppedBehind  = "behind"  // more live events were waiting than maxLiveWaiting
)

// drop closes the connection and reports why, once, unless it was closed before.
func (ws *WebSocket) drop(why string) {
	ws.dropOnce.Do(func() {
		if ws.onDropped != nil && ws.Context.Err() == nil {
			ws.onDropped(why)
		}
	})
	ws.close()
}

// close ends the connection; its receiving loop then cleans up.
func (ws *WebSocket) close() {
	ws.cancel()
	_ = ws.conn.Close()
}
