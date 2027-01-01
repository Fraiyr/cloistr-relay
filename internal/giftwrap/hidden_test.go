package giftwrap

import (
	"context"
	"strings"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func TestPrivateMessagesAreForThePeopleTheyName(t *testing.T) {
	alice, bob, once := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("e", 64)
	to := func(kind int, by string) *nostr.Event {
		return &nostr.Event{Kind: kind, PubKey: by, Tags: nostr.Tags{{"t", "x"}, {"p", alice}}}
	}
	thread := &nostr.Event{Kind: 1059, PubKey: once, Tags: nostr.Tags{{"t", "x"}}}
	for _, tc := range []struct {
		what         string
		reader       string
		evt          *nostr.Event
		open, strict bool // hidden
	}{
		{"wrap, recipient", alice, to(1059, once), false, false},
		{"wrap, another", bob, to(1059, once), true, true},
		{"wrap, not signed in", "", to(1059, once), true, true},
		{"second kind of wrap, not signed in", "", to(1060, once), true, true},
		{"thread, not signed in", "", thread, false, true},
		{"thread, signed in", bob, thread, false, true},
		{"old message, recipient", alice, to(4, bob), false, false},
		{"old message, author", bob, to(4, bob), false, false},
		{"old message, another", once, to(4, bob), true, true},
		{"note", "", to(1, bob), false, false},
	} {
		if got := notFor(tc.reader, tc.evt, false); got != tc.open {
			t.Errorf("%s: hidden=%v", tc.what, got)
		}
		if got := notFor(tc.reader, tc.evt, true); got != tc.strict {
			t.Errorf("%s, strict: hidden=%v", tc.what, got)
		}
	}
	for _, strict := range []bool{true, false} {
		r := khatru.NewRelay()
		RegisterHandlers(r, &Config{RequireAuthForGiftWrap: strict})
		if len(r.HideEvent) != 1 || len(r.PreventBroadcast) != 1 || !r.HideEvent[0](context.Background(), to(1059, once)) {
			t.Errorf("strict=%v: not checked", strict)
		}
	}
}

func TestReadsOfPrivateMessages(t *testing.T) {
	alice, bob := strings.Repeat("a", 64), strings.Repeat("b", 64)
	p := func(keys ...string) nostr.TagMap { return nostr.TagMap{"p": keys} }
	for _, tc := range []struct {
		what   string
		reader string
		filter nostr.Filter
		read   string // what the answer starts with, "" for allowed
		count  string
	}{
		{"own", alice, nostr.Filter{Kinds: []int{1059}, Tags: p(alice)}, "", ""},
		{"own, not signed in", "", nostr.Filter{Kinds: []int{1059}, Tags: p(alice)}, "auth-required", "auth-required"},
		{"another's", bob, nostr.Filter{Kinds: []int{1059, 1060}, Tags: p(alice)}, "restricted", "restricted"},
		{"own and another's", bob, nostr.Filter{Kinds: []int{1059}, Tags: p(alice, bob)}, "", "restricted"},
		{"thread", "", nostr.Filter{Kinds: []int{1059}, Tags: nostr.TagMap{"t": {"x"}}}, "", ""},
		{"wraps and notes to somebody", "", nostr.Filter{Kinds: []int{1, 1059}, Tags: p(alice)}, "", "auth-required"},
		{"anything to somebody", "", nostr.Filter{Tags: p(alice)}, "", "auth-required"},
		{"anything by somebody", "", nostr.Filter{Authors: []string{alice}}, "", "auth-required"},
		{"anything by somebody else", bob, nostr.Filter{Authors: []string{alice}}, "", "restricted"},
		{"anything by me", alice, nostr.Filter{Authors: []string{alice}}, "", ""},
		{"everything", alice, nostr.Filter{}, "", "restricted"},
		{"old messages by somebody", "", nostr.Filter{Kinds: []int{4}, Authors: []string{alice}}, "auth-required", "auth-required"},
		{"old messages by me", alice, nostr.Filter{Kinds: []int{4}, Authors: []string{alice}}, "", ""},
		{"old messages by me to another", alice, nostr.Filter{Kinds: []int{4}, Authors: []string{alice}, Tags: p(bob)}, "", "restricted"},
		{"all old messages", "", nostr.Filter{Kinds: []int{4}}, "auth-required", "auth-required"},
		{"notes", "", nostr.Filter{Kinds: []int{1}, Tags: p(alice)}, "", ""},
	} {
		for what, ask := range map[string]struct {
			f    func(string, nostr.Filter) (bool, string)
			want string
		}{"read": {refuseRead, tc.read}, "count": {refuseCountOfOthers, tc.count}} {
			refused, msg := ask.f(tc.reader, tc.filter)
			if refused != (ask.want != "") || !strings.HasPrefix(msg, ask.want) {
				t.Errorf("%s of %s: %v %q, want %q", what, tc.what, refused, msg, ask.want)
			}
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
