package khatru

// Added by Cloistr; not in upstream khatru v0.19.1.

import "runtime/debug"

// closeOnFault, deferred in a goroutine that serves ws, keeps a fault there to
// that connection: it is logged and the connection closed.
func (rl *Relay) closeOnFault(ws *WebSocket) {
	if fault := recover(); fault != nil {
		rl.Log.Printf("fault while serving a connection, closing it: %v\n%s", fault, debug.Stack())
		if rl.OnFault != nil {
			rl.OnFault()
		}
		ws.cancel()
		_ = ws.conn.Close()
	}
}
