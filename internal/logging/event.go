package logging

import "github.com/nbd-wtf/go-nostr"

// withheld stands in a log for what would name a private event.
const withheld = "withheld"

// IsGiftWrap says whether evt is a private message (NIP-59). It has no line in the
// log and is in no count of events; one that is refused is logged without a name.
func IsGiftWrap(evt *nostr.Event) bool {
	return evt.Kind == 13 || evt.Kind == 1059 || evt.Kind == 1060
}

// IsPrivate is IsGiftWrap, and also true for old private messages (NIP-04) and for
// messages to signers (NIP-46) and wallets (NIP-47), which have no line either.
func IsPrivate(evt *nostr.Event) bool {
	switch evt.Kind {
	case 4, 24133, 23194, 23195:
		return true
	}
	return IsGiftWrap(evt)
}

// EventID returns the start of evt's id for a log, but not that of a private
// event. Log lines and traces about events use this, never evt.ID.
func EventID(evt *nostr.Event) string {
	if IsPrivate(evt) {
		return withheld
	}
	return start(evt.ID)
}

// EventKey is EventID for the key that signed evt.
func EventKey(evt *nostr.Event) string {
	if IsPrivate(evt) {
		return withheld
	}
	return start(evt.PubKey)
}

func start(s string) string { return s[:min(8, len(s))] }
