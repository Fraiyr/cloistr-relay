package search

import (
	"context"
	"fmt"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// A search gives as many results as if what is hidden from the client did not
// exist.
func TestHiddenEventsDoNotShortenASearch(t *testing.T) {
	db := testDB(t)
	defer func() { _ = db.Close() }()
	setupSearchTable(t, db)
	sb := NewSearchBackend(db, DefaultSearchKinds)
	if err := sb.InitSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	author, _ := nostr.GetPublicKey(nostr.GeneratePrivateKey())
	defer func() { _, _ = db.Exec(`DELETE FROM event WHERE pubkey = $1`, author) }()
	for i := range 250 {
		tags, content := `[["hidden","yes"]]`, "pomegranate pomegranate pomegranate" // ranks first
		if i >= 240 {
			tags, content = `[]`, "one pomegranate among several other words"
		}
		if _, err := db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, $2, $3, 1, $4, $5, '')`,
			author[:56]+fmt.Sprintf("%08x", i), author, 1_700_000_000+i, tags, content); err != nil {
			t.Fatal(err)
		}
	}
	relay := khatru.NewRelay()
	relay.HideEvent = append(relay.HideEvent, func(_ context.Context, evt *nostr.Event) bool { return evt.Tags.Find("hidden") != nil })
	for _, limit := range []int{1, 7, 50} {
		filter := nostr.Filter{Authors: []string{author}, Search: "pomegranate", Limit: limit}
		ch, err := sb.QueryEvents(relay.WithHiding(context.Background()), filter)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]bool{}
		for evt := range ch {
			if evt.Tags.Find("hidden") != nil {
				t.Fatal("a hidden event")
			}
			got[evt.ID] = true
		}
		if want := min(limit, 10); len(got) != want {
			t.Errorf("limit %d: %d results, want %d", limit, len(got), want)
		}
	}
}
