package haven

import (
	"context"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// noKind matches no event. An empty list of kinds would match all of them.
const noKind = -1

// publicKinds returns kinds without the private ones.
func (r *Router) publicKinds(kinds []int) []int {
	public := make([]int, 0, len(kinds))
	for _, kind := range kinds {
		if !r.privateKinds[kind] {
			public = append(public, kind)
		}
	}
	if len(public) == 0 {
		return []int{noKind}
	}
	return public
}

// hidePrivateEvents keeps events of private kinds from everyone but their
// author, stored and new, whatever the filter: one that names no kinds, only an
// author or an id, asks for private events too.
func (r *Router) hidePrivateEvents(relay *khatru.Relay) {
	hidden := func(reader string, evt *nostr.Event) bool {
		return r.privateKinds[evt.Kind] && reader != evt.PubKey
	}
	relay.HideEvent = append(relay.HideEvent, func(ctx context.Context, evt *nostr.Event) bool {
		return hidden(khatru.GetAuthed(ctx), evt)
	})
	relay.PreventBroadcast = append(relay.PreventBroadcast, func(ws *khatru.WebSocket, evt *nostr.Event) bool {
		return hidden(ws.AuthedPublicKey, evt)
	})
}
