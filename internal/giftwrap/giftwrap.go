// Package giftwrap implements NIP-59 Gift Wrap event handling
//
// NIP-59 defines encrypted event wrapping with three layers:
// - Rumor: The original unsigned event
// - Seal (kind 13): Wraps the rumor with sender's key
// - Gift Wrap (kind 1059): Wraps sealed event with ephemeral key
//
// What names a person in its p tag is for that person: a gift wrap (1059, 1060) or
// an old private message (4, also for its author) is served, live, stored or in a
// sync, only to a connection that has signed in as them. This always holds.
//
// A gift wrap without a p tag names nobody. Messages in private threads are like
// that: members find them by a tag that many unrelated threads share. They are
// served to any reader, unless RequireAuthForGiftWrap is set, which keeps to the
// letter of NIP-59 and serves them to nobody.
package giftwrap

import (
	"context"
	"log"
	"slices"
	"sync"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

const (
	// KindSeal is the kind number for sealed events (NIP-59)
	KindSeal = 13
	// KindGiftWrap is the kind number for gift-wrapped events (NIP-59)
	KindGiftWrap = 1059

	kindOldMessage = 4 // NIP-04
)

// privateKinds are private to the people they name.
var privateKinds = []int{kindOldMessage, KindGiftWrap, 1060}

// Config holds NIP-59 configuration
type Config struct {
	// Enabled activates NIP-59 gift wrap support
	Enabled bool
	// RequireAuthForGiftWrap requires NIP-42 auth to query gift wrap events
	RequireAuthForGiftWrap bool
}

// DefaultConfig returns sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Enabled:                true,
		RequireAuthForGiftWrap: true,
	}
}

// Handler manages NIP-59 gift wrap event handling
type Handler struct {
	config *Config
}

// NewHandler creates a new NIP-59 handler
func NewHandler(cfg *Config) *Handler {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	return &Handler{config: cfg}
}

// RejectGiftWrapFilter restricts access to gift wrap events
// Only allows queries for kind 1059 if:
// 1. The user is authenticated (NIP-42)
// 2. The filter includes a #p tag matching the authenticated pubkey
func (h *Handler) RejectGiftWrapFilter() func(context.Context, nostr.Filter) (bool, string) {
	return func(ctx context.Context, filter nostr.Filter) (bool, string) {
		// Check if filter includes gift wrap kind
		hasGiftWrap := false
		for _, k := range filter.Kinds {
			if k == KindGiftWrap {
				hasGiftWrap = true
				break
			}
		}

		// If not querying gift wrap, allow
		if !hasGiftWrap {
			return false, ""
		}

		// Gift wrap queries require authentication
		if !h.config.RequireAuthForGiftWrap {
			return false, ""
		}

		// Get authenticated pubkey from context
		authedPubkey := khatru.GetAuthed(ctx)
		if authedPubkey == "" {
			return true, "auth-required: authentication required to query gift wrap events"
		}

		// Check if filter includes the authenticated pubkey in #p tags
		pTags := filter.Tags["p"]
		if len(pTags) == 0 {
			return true, "restricted: must filter by your pubkey when querying gift wrap events"
		}

		// Verify the authenticated pubkey is in the filter
		found := false
		for _, p := range pTags {
			if p == authedPubkey {
				found = true
				break
			}
		}

		if !found {
			return true, "restricted: can only query gift wrap events addressed to you"
		}

		return false, ""
	}
}

// OverwriteGiftWrapFilter ensures kind 1059 queries are always filtered by recipient
// This adds the authenticated pubkey to the #p filter if missing
func (h *Handler) OverwriteGiftWrapFilter() func(context.Context, *nostr.Filter) {
	return func(ctx context.Context, filter *nostr.Filter) {
		// Check if filter includes gift wrap kind
		hasGiftWrap := false
		for _, k := range filter.Kinds {
			if k == KindGiftWrap {
				hasGiftWrap = true
				break
			}
		}

		if !hasGiftWrap {
			return
		}

		// Get authenticated pubkey
		authedPubkey := khatru.GetAuthed(ctx)
		if authedPubkey == "" {
			return
		}

		// Ensure #p tag filter includes only the authenticated pubkey
		if filter.Tags == nil {
			filter.Tags = make(nostr.TagMap)
		}
		filter.Tags["p"] = []string{authedPubkey}
	}
}

// rejectCount refuses to count gift wraps for anyone but their recipient. A
// filter without kinds counts them too.
func rejectCount(ctx context.Context, filter nostr.Filter) (bool, string) {
	return refuseCount(khatru.GetAuthed(ctx), filter)
}

func refuseCount(reader string, filter nostr.Filter) (bool, string) {
	if len(filter.Kinds) > 0 && !slices.Contains(filter.Kinds, KindGiftWrap) {
		return false, ""
	}
	if reader == "" {
		return true, "auth-required: authentication required to count gift wrap events"
	}
	to := filter.Tags["p"]
	if len(to) == 0 || slices.ContainsFunc(to, func(p string) bool { return p != reader }) {
		return true, "restricted: name the kinds to count, or only yourself in #p to count gift wraps"
	}
	return false, ""
}

// namesReader says whether evt is private to the people it names, and if so
// whether reader is one of them.
func namesReader(reader string, evt *nostr.Event) (private, may bool) {
	if !slices.Contains(privateKinds, evt.Kind) || evt.Tags.Find("p") == nil {
		return false, true
	}
	if reader == "" {
		return true, false
	}
	return true, evt.Tags.FindWithValue("p", reader) != nil || (evt.Kind == kindOldMessage && evt.PubKey == reader)
}

// notFor says whether evt must not be served to reader. strict: nor a gift wrap
// that names nobody.
func notFor(reader string, evt *nostr.Event, strict bool) bool {
	private, may := namesReader(reader, evt)
	return !may || (strict && !private && evt.Kind == KindGiftWrap)
}

// refuseRead refuses a filter that asks for other people's private messages and
// nothing else, so that the client signs in instead of taking an empty answer for
// "no messages". In a filter that asks for more, they are left out.
func refuseRead(reader string, filter nostr.Filter) (bool, string) {
	if len(filter.Kinds) == 0 || slices.ContainsFunc(filter.Kinds, func(k int) bool { return !slices.Contains(privateKinds, k) }) {
		return false, ""
	}
	to := filter.Tags["p"]
	onlyOld := !slices.ContainsFunc(filter.Kinds, func(k int) bool { return k != kindOldMessage })
	if len(to) == 0 && !onlyOld {
		return false, "" // gift wraps that name nobody
	}
	if reader == "" {
		return true, "auth-required: private messages are only for the people they name"
	}
	if len(to) == 0 || slices.Contains(to, reader) || (onlyOld && slices.Contains(filter.Authors, reader)) {
		return false, ""
	}
	return true, "restricted: private messages are only for the people they name"
}

// leavesOut says whether the answer to filter may lack private messages only
// because reader has not signed in. The client is then asked to, beside the answer.
func leavesOut(reader string, filter nostr.Filter) bool {
	return reader == "" && len(filter.Tags["p"]) > 0 &&
		(len(filter.Kinds) == 0 || slices.ContainsFunc(filter.Kinds, func(k int) bool { return slices.Contains(privateKinds, k) }))
}

// refuseCountOfOthers refuses to count what names somebody else, or who wrote old
// private messages. A filter without kinds counts those too.
func refuseCountOfOthers(reader string, filter nostr.Filter) (bool, string) {
	all := len(filter.Kinds) == 0
	if !all && !slices.ContainsFunc(filter.Kinds, func(k int) bool { return slices.Contains(privateKinds, k) }) {
		return false, ""
	}
	others := func(keys []string) bool {
		return slices.ContainsFunc(keys, func(k string) bool { return k != reader })
	}
	old := all || slices.Contains(filter.Kinds, kindOldMessage)
	if !others(filter.Tags["p"]) && (!old || len(filter.Tags["p"])+len(filter.Authors) > 0 && !others(filter.Authors)) {
		return false, ""
	}
	if reader == "" {
		return true, "auth-required: private messages are only for the people they name"
	}
	return true, "restricted: name other kinds to count, or only yourself"
}

// RegisterHandlers registers NIP-59 handlers with the relay
func RegisterHandlers(relay *khatru.Relay, cfg *Config) *Handler {
	handler := NewHandler(cfg)

	// BOTH restrictions are registered together or not at all. Gating only the
	// reject handler on the config would leave the overwrite handler rewriting
	// every authenticated reader's #p filter to their own pubkey, so anonymous
	// readers would work and logged-in ones would silently get nothing. That
	// half-state passes a casual check and is the exact shape of bug this
	// codebase keeps shipping, so the two are bound here deliberately.
	if cfg.RequireAuthForGiftWrap {
		// Restrict gift wrap queries to authenticated recipients
		relay.RejectFilter = append(relay.RejectFilter, handler.RejectGiftWrapFilter())

		// Overwrite gift wrap filters to enforce recipient matching
		relay.OverwriteFilter = append(relay.OverwriteFilter, handler.OverwriteGiftWrapFilter())

		relay.RejectCountFilter = append(relay.RejectCountFilter, rejectCount)
	}

	// Once per connection, for some clients ask their user each time.
	var asked sync.Map // *khatru.WebSocket
	relay.OnDisconnect = append(relay.OnDisconnect, func(ctx context.Context) { asked.Delete(khatru.GetConnection(ctx)) })
	relay.RejectFilter = append(relay.RejectFilter, func(ctx context.Context, filter nostr.Filter) (bool, string) {
		reader := khatru.GetAuthed(ctx)
		if refused, msg := refuseRead(reader, filter); refused {
			return true, msg // khatru asks, if that is why
		}
		if ws := khatru.GetConnection(ctx); ws != nil && leavesOut(reader, filter) {
			if _, before := asked.LoadOrStore(ws, true); !before {
				khatru.RequestAuth(ctx)
			}
		}
		return false, ""
	})
	relay.RejectCountFilter = append(relay.RejectCountFilter, func(ctx context.Context, filter nostr.Filter) (bool, string) {
		return refuseCountOfOthers(khatru.GetAuthed(ctx), filter)
	})

	// Filters can ask in many ways, by id or without kinds, so the events
	// themselves are checked, stored ones and new ones.
	relay.HideEvent = append(relay.HideEvent, func(ctx context.Context, evt *nostr.Event) bool {
		return notFor(khatru.GetAuthed(ctx), evt, cfg.RequireAuthForGiftWrap)
	})
	relay.PreventBroadcast = append(relay.PreventBroadcast, func(ws *khatru.WebSocket, evt *nostr.Event) bool {
		return notFor(ws.AuthedPublicKey, evt, cfg.RequireAuthForGiftWrap)
	})

	if cfg.RequireAuthForGiftWrap {
		log.Printf("NIP-59 gift wrap enabled: recipient-gated, auth required to query")
	} else {
		log.Printf("NIP-59 gift wrap enabled: for the people they name; those that name nobody, for any reader")
	}

	return handler
}
