package wot

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// Sealed messages have a new key each time, so a limit per key would never hold.
// They count against whoever signed in, at the rate of somebody unknown, and need
// no proof of work, as if the one-time key itself had signed in.
func TestSealedMessagesCountAgainstWhoSignedIn(t *testing.T) {
	const perSecond = 3
	h := NewHandler(nil, nil, &Config{Policies: map[TrustLevel]TrustPolicy{
		TrustLevelUnknown: {EventsPerSecond: perSecond, RequirePoW: true, MinPoWDifficulty: 60},
	}})
	r := khatru.NewRelay()
	r.OnConnect = append(r.OnConnect, khatru.RequestAuth)
	r.RejectEvent = append(r.RejectEvent, h.RejectEventByTrust())
	r.StoreEvent = append(r.StoreEvent, func(context.Context, *nostr.Event) error { return nil })
	server := httptest.NewUnstartedServer(r)
	r.ServiceURL = "ws://" + server.Listener.Addr().String()
	server.Start()
	defer server.Close()

	sender := nostr.GeneratePrivateKey()
	send := func(key string, n int) (taken int, why string) {
		t.Helper()
		conn, err := nostr.RelayConnect(context.Background(), r.ServiceURL)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		// Any answer comes after the request to sign in.
		if _, err := conn.QuerySync(context.Background(), nostr.Filter{Kinds: []int{1}}); err != nil {
			t.Fatal(err)
		}
		if err := conn.Auth(context.Background(), func(evt *nostr.Event) error { return evt.Sign(key) }); err != nil {
			t.Fatal(err)
		}
		for range n {
			evt := nostr.Event{Kind: 1059, CreatedAt: nostr.Now(), Content: "sealed"}
			if err := evt.Sign(nostr.GeneratePrivateKey()); err != nil {
				t.Fatal(err)
			}
			if err := conn.Publish(context.Background(), evt); err != nil {
				why = err.Error()
				continue
			}
			taken++
		}
		return taken, why
	}
	// A message to a group of ten, in one go.
	if taken, why := send(sender, 11); taken != 11 {
		t.Errorf("a group of ten: %d of 11 taken, %q", taken, why)
	}
	taken, why := send(sender, 40)
	if rest := sealedAtOnce - 11; taken < rest || taken > rest+perSecond || !strings.Contains(why, "rate-limited") {
		t.Errorf("then %d of 40 taken, %q; want about %d and a limit", taken, why, rest)
	}
	// A new connection is no new sender, and another sender has their own limit.
	if taken, _ := send(sender, 10); taken > perSecond {
		t.Errorf("connected again, %d more taken", taken)
	}
	if taken, why := send(nostr.GeneratePrivateKey(), sealedAtOnce); taken != sealedAtOnce {
		t.Errorf("another sender: %d taken, %q", taken, why)
	}
}
