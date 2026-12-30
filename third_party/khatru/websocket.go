package khatru

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/puzpuzpuz/xsync/v3"
)

type WebSocket struct {
	conn      *websocket.Conn
	mutex     sync.Mutex
	writeWait time.Duration // Cloistr: the relay's WriteWait

	// original request
	Request *http.Request

	// this Context will be canceled whenever the connection is closed from the client side or server-side.
	Context context.Context
	cancel  context.CancelFunc

	// nip42
	Challenge       string
	AuthedPublicKey string
	Authed          chan struct{}

	// nip77
	negentropySessions *xsync.MapOf[string, *NegentropySession]

	// Cloistr: ends the open REQ of each name. Only the goroutine that receives
	// this connection's messages uses it.
	reads map[string]context.CancelCauseFunc

	authLock sync.Mutex
}

func (ws *WebSocket) WriteJSON(any any) error {
	return ws.write(func() error { return ws.conn.WriteJSON(any) })
}

func (ws *WebSocket) WriteMessage(t int, b []byte) error {
	return ws.write(func() error { return ws.conn.WriteMessage(t, b) })
}

// write gives send a deadline. Cloistr: upstream has none. A write that fails
// closes the connection: part of a message may be out, so nothing can follow it.
func (ws *WebSocket) write(send func() error) error {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	err := ws.conn.SetWriteDeadline(time.Now().Add(ws.writeWait))
	if err == nil {
		err = send()
	}
	if err != nil {
		ws.cancel()
		_ = ws.conn.Close()
	}
	return err
}
