package storage_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// The Reader replaces the library's read loop, so on a real database it must
// give the same events in the same order, whatever the filter.
func TestReaderAnswersLikeTheLibrary(t *testing.T) {
	ctx := context.Background()
	db, err := sqlx.Open("postgres", testDBURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	backend := &postgresql.PostgresBackend{DB: db, QueryLimit: 1000, QueryIDsLimit: 500, QueryAuthorsLimit: 500, QueryKindsLimit: 50, QueryTagsLimit: 1000}
	if err := backend.Init(); err != nil {
		t.Fatal(err)
	}
	sk := nostr.GeneratePrivateKey()
	pk, _ := nostr.GetPublicKey(sk)
	var ids []string
	for i := range 12 {
		evt := nostr.Event{Kind: 30000 + i%3, CreatedAt: nostr.Timestamp(1_700_000_000 + i/2), Content: `quote " and é 東京`, Tags: nostr.Tags{{"d", string(rune('a' + i))}, {"t", "x"}}}
		if err := evt.Sign(sk); err != nil {
			t.Fatal(err)
		}
		if err := backend.SaveEvent(ctx, &evt); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = backend.DeleteEvent(ctx, &evt) }()
		ids = append(ids, evt.ID)
	}
	since, until := nostr.Timestamp(1_700_000_001), nostr.Timestamp(1_700_000_004)
	by := []string{pk}
	filters := map[string]nostr.Filter{
		"author":       {Authors: by},
		"ids":          {IDs: ids[:3]},
		"kinds":        {Authors: by, Kinds: []int{30000, 30002}},
		"limit":        {Authors: by, Limit: 5},
		"tag":          {Authors: by, Tags: nostr.TagMap{"d": {"a", "c"}, "t": {"x"}}},
		"time":         {Authors: by, Since: &since, Until: &until},
		"nothing":      {Authors: by, Kinds: []int{1}},
		"no such kind": {Authors: by, Kinds: []int{1 << 40}},
	}
	reader := storage.NewReader(backend)
	all := func(ch chan *nostr.Event, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		events := []*nostr.Event{}
		for evt := range ch {
			events = append(events, evt)
		}
		out, _ := json.Marshal(events)
		return string(out)
	}
	for name, filter := range filters {
		want := all(backend.QueryEvents(ctx, filter))
		if got := all(reader.QueryEvents(ctx, filter)); got != want {
			t.Errorf("%s: got %s, want %s", name, got, want)
		}
		if (want == "[]") != (name == "nothing" || name == "no such kind") {
			t.Errorf("%s: this case proves nothing: %s", name, want)
		}
	}
	if _, err := reader.QueryEvents(ctx, nostr.Filter{Tags: nostr.TagMap{"d": {"a\x00"}}}); err == nil {
		t.Error("control: PostgreSQL took a NUL byte")
	}
}
