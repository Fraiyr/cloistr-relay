package main

import (
	"context"
	"testing"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

// The RSS feed holds only what the relay would give to anybody.
func TestFeedsReadAsAStranger(t *testing.T) {
	db := sqlx.NewDb(testdb.Open(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable"), "postgres")
	store := &postgresql.PostgresBackend{DB: db, QueryLimit: 100, QueryIDsLimit: 100, QueryAuthorsLimit: 100, QueryKindsLimit: 50, QueryTagsLimit: 100}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	key := nostr.GeneratePrivateKey()
	author, _ := nostr.GetPublicKey(key)
	defer func() { _, _ = db.Exec(`DELETE FROM event WHERE pubkey = $1`, author) }()
	for _, content := range []string{"open", "hidden"} {
		evt := signed(t, key, 1, content)
		if err := store.SaveEvent(context.Background(), &evt); err != nil {
			t.Fatal(err)
		}
	}
	r := khatru.NewRelay()
	r.HideEvent = append(r.HideEvent, func(ctx context.Context, evt *nostr.Event) bool {
		return khatru.GetAuthed(ctx) == "" && evt.Content == "hidden"
	})
	ch, err := strangerQuerier{r, storage.NewReader(store)}.QueryEvents(context.Background(), nostr.Filter{Authors: []string{author}, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for evt := range ch {
		got = append(got, evt.Content)
	}
	if len(got) != 1 || got[0] != "open" {
		t.Errorf("the feed reads %v, want only the open one", got)
	}
}
