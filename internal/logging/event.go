package logging

import "github.com/nbd-wtf/go-nostr"

// withheld stands in a log for what would name a private message.
const withheld = "withheld"

// IsPrivate says whether evt is a private message.
//
// A gift wrap (NIP-59) carries a made-up created_at and a one-time key, so that
// nobody can tell who wrote to whom, or when. A log line has the true time, and
// the client's address is logged when it connects, which for a gift wrap is the
// same moment. With the id or the key beside them, whoever has the logs and the
// events has sender, recipient and time. So a private message leaves no line of
// its own when all goes well, and is not named when it does not.
func IsPrivate(evt *nostr.Event) bool {
	return evt.Kind == 13 || evt.Kind == 1059 || evt.Kind == 1060
}

// EventID returns the start of evt's id for a log, but not that of a private
// message. Log lines and traces about events use this, never evt.ID.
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

func start(s string) string { return s[:min(16, len(s))] }
