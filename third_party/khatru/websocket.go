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
	conn *websocket.Conn

	// Cloistr: what waits to be written; see outgoing.go.
	answers   chan outgoing
	live      chan outgoing
	writeWait time.Duration // the relay's WriteWait
	onDropped func(string)  // the relay's OnClientDropped
	dropOnce  sync.Once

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

	// Cloistr: the open REQs by name, under clientsMutex.
	reads map[string]*openRead

	authLock sync.Mutex
}
