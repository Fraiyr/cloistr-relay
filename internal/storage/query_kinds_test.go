package storage_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// Filters with several kinds have a query of their own. Whatever is asked, it must
// give the same events in the same order as the library's.
func TestSeveralKindsAnswerLikeTheLibrary(t *testing.T) {
	ctx := context.Background()
	db, err := sqlx.Open("postgres", testDBURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	backend := &postgresql.PostgresBackend{DB: db, QueryLimit: 300, QueryIDsLimit: 500, QueryAuthorsLimit: 500, QueryKindsLimit: 50, QueryTagsLimit: 1000}
	if err := backend.Init(); err != nil {
		t.Fatal(err)
	}
	// Kinds and a time that nothing else in the test database has.
	const first, start, seconds = 51_000, 1_500_000_000, 400
	author, _ := nostr.GetPublicKey(nostr.GeneratePrivateKey())
	remove := func() { _, _ = db.Exec(`DELETE FROM event WHERE kind BETWEEN $1 AND $2`, first, first+99) }
	remove()
	defer remove()
	// 3,000 events of 60 kinds, several in each second; a kind is the rarer the
	// higher it is, and every tenth is not there.
	if _, err := db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
		SELECT md5($1 || n) || md5(n || $1), $1, $2 + (random() * $3)::int, kind, '[["t","x"]]', 'x', ''
		FROM (SELECT n, $4 + (60 * random() * random() * random())::int AS kind FROM generate_series(1, 3000) n) k WHERE kind % 10 <> 7`,
		author, start, seconds, first); err != nil {
		t.Fatal(err)
	}
	reader := storage.NewReader(backend)
	ids := func(ch chan *nostr.Event, err error) (ids []string) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		for evt := range ch {
			ids = append(ids, evt.ID)
		}
		return ids
	}
	at := func(s int64) *nostr.Timestamp { v := nostr.Timestamp(s); return &v }
	var filters []nostr.Filter
	for range 400 {
		f := nostr.Filter{Limit: []int{0, 1, 2, 7, 50, 299, 300, 1000}[rand.IntN(8)]}
		for range 2 + rand.IntN([]int{2, 8, 48}[rand.IntN(3)]) {
			f.Kinds = append(f.Kinds, first+rand.IntN(70)) // the same one twice as well
		}
		if rand.IntN(2) == 0 {
			f.Since = at(start + rand.Int64N(seconds))
		}
		if rand.IntN(2) == 0 {
			f.Until = at(start + rand.Int64N(seconds))
		}
		filters = append(filters, f)
	}
	two := []int{first, first + 1}
	filters = append(filters,
		nostr.Filter{Kinds: []int{first + 7, first + 17}},                              // none there
		nostr.Filter{Kinds: []int{first + 7, first}},                                   // one of them
		nostr.Filter{Kinds: []int{first, 1 << 40, -1 << 40}},                           // not in the column
		nostr.Filter{Kinds: []int{1 << 40, 1 << 41}},                                   // none in the column
		nostr.Filter{Kinds: two, Since: at(math.MaxInt64)},                             // after all time
		nostr.Filter{Kinds: two, Until: at(math.MinInt64)},                             // before it
		nostr.Filter{Kinds: two, Since: at(math.MinInt64), Until: at(math.MaxInt64)},   // all of it
		nostr.Filter{Kinds: two, Since: at(start + 9), Until: at(start + 9), Limit: 2}, // one second
		nostr.Filter{Kinds: two, Since: at(start + 10), Until: at(start + 9)},          // upside down
		nostr.Filter{Kinds: two, Authors: []string{author}, Limit: 20},                 // with an author
		nostr.Filter{Kinds: two, Tags: nostr.TagMap{"t": {"x"}}, Limit: 20},            // with a tag
	)
	found := 0
	for _, f := range filters {
		want, got := ids(backend.QueryEvents(ctx, f)), ids(reader.QueryEvents(ctx, f))
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%v: %d events, the library gives %d, or in another order", f, len(got), len(want))
		}
		if len(want) > 0 {
			found++
		}
	}
	if found < 200 {
		t.Errorf("only %d of %d filters found anything, so this shows little", found, len(filters))
	}
	if _, err := reader.QueryEvents(ctx, nostr.Filter{Kinds: make([]int, 51)}); err != postgresql.TooManyKinds {
		t.Errorf("51 kinds: %v", err)
	}
}
