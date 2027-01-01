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

func TestGiftWrapsAreCountedForTheirRecipient(t *testing.T) {
	alice, bob := strings.Repeat("a", 64), strings.Repeat("b", 64)
	to := func(p ...string) nostr.TagMap { return nostr.TagMap{"p": p} }
	for _, tc := range []struct {
		what    string
		reader  string
		filter  nostr.Filter
		refused bool
	}{
		{"own", alice, nostr.Filter{Kinds: []int{KindGiftWrap}, Tags: to(alice)}, false},
		{"another's", bob, nostr.Filter{Kinds: []int{KindGiftWrap}, Tags: to(alice)}, true},
		{"own and another's", bob, nostr.Filter{Kinds: []int{KindGiftWrap}, Tags: to(bob, alice)}, true},
		{"anybody's", alice, nostr.Filter{Kinds: []int{1, KindGiftWrap}}, true},
		{"not signed in", "", nostr.Filter{Kinds: []int{KindGiftWrap}, Tags: to(alice)}, true},
		{"no kinds", alice, nostr.Filter{}, true},
		{"no kinds, own", alice, nostr.Filter{Tags: to(alice)}, false},
		{"notes", "", nostr.Filter{Kinds: []int{1}}, false},
	} {
		if refused, msg := refuseCount(tc.reader, tc.filter); refused != tc.refused {
			t.Errorf("%s: refused=%v %s", tc.what, refused, msg)
		}
	}
}
