package pubsub

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/redis/go-redis/v9"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/named"
)

// Messages of signers and wallets go to those who name one of the two sides, be they
// sent to this pod or come from another one; and who names nobody is told.
func TestMessagesGoToWhoNamesASide(t *testing.T) {
	r := khatru.NewRelay()
	named.Register(r)
	ps := New(nil, r, nil)
	server := httptest.NewServer(r)
	defer server.Close()
	ctx := context.Background()
	connect := func() *nostr.Relay {
		conn, err := nostr.RelayConnect(ctx, "ws"+strings.TrimPrefix(server.URL, "http"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	key := nostr.GeneratePrivateKey()
	sender, _ := nostr.GetPublicKey(key)
	recipient, _ := nostr.GetPublicKey(nostr.GeneratePrivateKey())
	stranger := strings.Repeat("e", 64)
	all := []int{24133, 23194, 23195, 23196, 23197}
	keys := func(n int) []string { return append(slices.Repeat([]string{stranger}, n-1), recipient) }
	p := func(keys ...string) nostr.TagMap { return nostr.TagMap{"p": keys} }

	for what, filters := range map[string]nostr.Filters{
		"the kind":                       {{Kinds: []int{24133}}},
		"the wallets' kind":              {{Kinds: []int{23195}, Tags: nostr.TagMap{"e": {stranger}}}},
		"it among others":                {{Kinds: []int{1, 24133}}},
		"a list that is too long":        {{Kinds: all, Tags: p(keys(101)...)}},
		"a part of a key":                {{Kinds: all, Authors: []string{sender[:10]}}},
		"nobody":                         {{Kinds: all, Tags: p()}},
		"one filter names, one does not": {{Kinds: all, Tags: p(recipient)}, {Kinds: all}},
	} {
		sub, err := connect().Subscribe(ctx, filters)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case why := <-sub.ClosedReason:
			if !strings.HasPrefix(why, "restricted: name the recipient (#p)") {
				t.Errorf("%s: %q", what, why)
			}
		case <-sub.EndOfStoredEvents:
			t.Errorf("%s: answered", what)
		case <-time.After(5 * time.Second):
			t.Errorf("%s: no answer", what)
		}
	}

	gets := map[string]bool{"the recipient": true, "the sender": true, "one of 100": true, "the sender, by an event": true,
		"two filters": true, "everything": false, "everything lately": false, "somebody else": false}
	since := nostr.Now() - 10
	subs := map[string]*nostr.Subscription{}
	for what, filters := range map[string]nostr.Filters{
		"the recipient":           {{Kinds: all, Tags: p(recipient)}},
		"the sender":              {{Kinds: all, Authors: []string{sender}}},
		"one of 100":              {{Kinds: all, Tags: p(keys(100)...)}},
		"the sender, by an event": {{Kinds: all, Authors: []string{sender}, Tags: nostr.TagMap{"e": {stranger}}}},
		"two filters":             {{Kinds: []int{1}}, {Kinds: all, Tags: p(recipient)}},
		"everything":              {{}},
		"everything lately":       {{Since: &since}},
		"somebody else":           {{Kinds: all, Tags: p(stranger)}},
	} {
		sub, err := connect().Subscribe(ctx, filters)
		if err != nil {
			t.Fatal(err)
		}
		<-sub.EndOfStoredEvents
		subs[what] = sub
	}
	from := connect()
	for _, kind := range append(all, 20_001) {
		for _, way := range []string{"to this pod", "from another pod"} {
			evt := nostr.Event{Kind: kind, CreatedAt: nostr.Now(), Content: way, Tags: nostr.Tags{{"p", recipient}, {"e", stranger}}}
			if err := evt.Sign(key); err != nil {
				t.Fatal(err)
			}
			if way == "to this pod" {
				_ = from.Publish(ctx, evt) // "nobody was listening" is no matter here
			} else {
				message, _ := json.Marshal(eventMessage{PodID: "another", Event: &evt})
				ps.handleMessage(&redis.Message{Payload: string(message)})
			}
			for what, sub := range subs {
				want := gets[what]
				if kind == 20_001 { // another fleeting kind: as ever
					want = strings.HasPrefix(what, "everything")
				}
				got := false
				wait := 2 * time.Second
				if !want {
					wait = 60 * time.Millisecond
				}
				select {
				case <-sub.Events:
					got = true
				case <-time.After(wait):
				}
				if got != want {
					t.Errorf("kind %d %s, asked for %s: got=%v, want %v", kind, way, what, got, want)
				}
			}
		}
	}
}
