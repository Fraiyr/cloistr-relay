package khatru

// Added by Cloistr; not in upstream khatru v0.19.1.

import "net/http"

// CloseConnections ends every open connection whose request matches, without a word.
func (rl *Relay) CloseConnections(matches func(r *http.Request) bool) {
	rl.clientsMutex.RLock()
	var ending []*WebSocket
	for ws := range rl.clients {
		if matches(ws.Request) {
			ending = append(ending, ws)
		}
	}
	rl.clientsMutex.RUnlock()
	for _, ws := range ending {
		ws.close()
	}
}
