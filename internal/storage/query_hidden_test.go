package storage_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// An answer is as long as if what is hidden from the client did not exist.
func TestHiddenEventsDoNotShortenAnAnswer(t *testing.T) {
	const second = 1_700_000_000
	ctx := context.Background()
	db, err := sqlx.Open("postgres", testDBURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	backend := &postgresql.PostgresBackend{DB: db, QueryLimit: 600, QueryIDsLimit: 500, QueryAuthorsLimit: 500, QueryKindsLimit: 50, QueryTagsLimit: 1000}
	if err := backend.Init(); err != nil {
		t.Fatal(err)
	}
	author, _ := nostr.GetPublicKey(nostr.GeneratePrivateKey())
	defer func() { _, _ = db.Exec(`DELETE FROM event WHERE pubkey = $1`, author) }()
	var all []*nostr.Event
	add := func(n int, hidden bool, at int64) {
		for range n {
			tags := nostr.Tags{}
			if hidden {
				tags = nostr.Tags{{"hidden", "yes"}}
			}
			all = append(all, &nostr.Event{ID: author[:56] + fmt.Sprintf("%08x", len(all)), PubKey: author, Kind: 1, CreatedAt: nostr.Timestamp(at), Tags: tags, Sig: fmt.Sprintf("%0128x", 1)})
		}
	}
	add(3, false, second)
	add(700, true, second) // more than one look takes, all in one second
	add(2, false, second-1)
	add(40, true, second-2)
	add(1, false, second-3)
	for _, evt := range all {
		if err := backend.SaveEvent(ctx, evt); err != nil {
			t.Fatal(err)
		}
	}
	reader := storage.NewReader(backend)

	relay := khatru.NewRelay()
	relay.HideEvent = append(relay.HideEvent, func(_ context.Context, evt *nostr.Event) bool { return evt.Tags.Find("hidden") != nil })
	for _, limit := range []int{1, 3, 4, 5, 6, 400} {
		ch, err := reader.QueryEvents(relay.WithHiding(ctx), nostr.Filter{Authors: []string{author}, Limit: limit})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for evt := range ch {
			if evt.Tags.Find("hidden") != nil {
				t.Fatal("a hidden event")
			}
			if slices.Contains(got, evt.ID) {
				t.Fatal("one event twice")
			}
			got = append(got, evt.ID)
		}
		if want := min(limit, 6); len(got) != want {
			t.Errorf("limit %d: %d events, want %d", limit, len(got), want)
		}
	}
}
