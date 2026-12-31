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

// rejectPrivateCount refuses a count that would include other people's private
// events: a count cannot leave them out one by one.
func (r *Router) rejectPrivateCount(ctx context.Context, filter nostr.Filter) (bool, string) {
	private := len(filter.Kinds) == 0
	for _, kind := range filter.Kinds {
		private = private || r.privateKinds[kind]
	}
	if !private {
		return false, ""
	}
	reader := khatru.GetAuthed(ctx)
	own := reader != "" && len(filter.Authors) > 0
	for _, author := range filter.Authors {
		own = own && author == reader
	}
	switch {
	case own:
		return false, ""
	case reader == "":
		return true, "auth-required: only your own private events can be counted; name public kinds, or sign in"
	}
	return true, "restricted: only your own private events can be counted; name public kinds, or yourself as the author"
}
