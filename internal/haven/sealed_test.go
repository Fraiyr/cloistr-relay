package haven

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// Somebody signed in may send a sealed message that a one-time key signed, in both
// kinds of HAVEN, and nothing else of another key.
func TestSealedMessagesOfAOneTimeKey(t *testing.T) {
	sender, recipient := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	to, _ := nostr.GetPublicKey(recipient)
	members := newTestMemberStore()
	members.AddMember(to, "premium", true)
	for name, reject := range map[string]func(context.Context, *nostr.Event) (bool, string){
		"one owner":  NewHandler(&Config{Enabled: true, OwnerPubkey: to, AllowPublicInboxWrite: true}).RejectEvent(),
		"many users": NewMultiUserHandler(&Config{Enabled: true, AllowPublicInboxWrite: true}, &MultiUserHandlerConfig{MemberStore: members}).RejectEvent(),
	} {
		r := khatru.NewRelay()
		r.OnConnect = append(r.OnConnect, khatru.RequestAuth)
		r.RejectEvent = append(r.RejectEvent, reject)
		r.StoreEvent = append(r.StoreEvent, func(context.Context, *nostr.Event) error { return nil })
		server := httptest.NewUnstartedServer(r)
		r.ServiceURL = "ws://" + server.Listener.Addr().String()
		server.Start()
		defer server.Close()
		conn, err := nostr.RelayConnect(context.Background(), r.ServiceURL)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		// Any answer comes after the request to sign in.
		if _, err := conn.QuerySync(context.Background(), nostr.Filter{Kinds: []int{1}}); err != nil {
			t.Fatal(err)
		}
		if err := conn.Auth(context.Background(), func(evt *nostr.Event) error { return evt.Sign(sender) }); err != nil {
			t.Fatal(err)
		}
		for kind, taken := range map[int]bool{1059: true, 1: false, 4: false, 14: false} {
			evt := nostr.Event{Kind: kind, CreatedAt: nostr.Now(), Content: "x", Tags: nostr.Tags{{"p", to}}}
			if err := evt.Sign(nostr.GeneratePrivateKey()); err != nil {
				t.Fatal(err)
			}
			if err := conn.Publish(context.Background(), evt); (err == nil) != taken {
				t.Errorf("%s, kind %d of another key: %v, want taken=%v", name, kind, err, taken)
			}
		}
	}
}
