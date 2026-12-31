package giftwrap

import (
	"context"
	"strings"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func TestGiftWrapsAreForTheirRecipient(t *testing.T) {
	alice, bob := strings.Repeat("a", 64), strings.Repeat("b", 64)
	wrap := &nostr.Event{Kind: KindGiftWrap, PubKey: strings.Repeat("e", 64), Tags: nostr.Tags{{"p", alice}}}
	note := &nostr.Event{Kind: 1, PubKey: bob, Tags: nostr.Tags{{"p", alice}}}
	for _, tc := range []struct {
		reader string
		evt    *nostr.Event
		hidden bool
	}{{alice, wrap, false}, {bob, wrap, true}, {"", wrap, true}, {"", note, false}} {
		if got := notFor(tc.reader, tc.evt); got != tc.hidden {
			t.Errorf("kind %d for %.4q: hidden=%v", tc.evt.Kind, tc.reader, got)
		}
	}
	for _, gated := range []bool{true, false} {
		r := khatru.NewRelay()
		RegisterHandlers(r, &Config{RequireAuthForGiftWrap: gated})
		hidden := false
		for _, hide := range r.HideEvent {
			hidden = hidden || hide(context.Background(), wrap)
		}
		if hidden != gated || len(r.PreventBroadcast) != len(r.HideEvent) {
			t.Errorf("gated=%v: hidden=%v, %d live checks", gated, hidden, len(r.PreventBroadcast))
		}
	}
}
