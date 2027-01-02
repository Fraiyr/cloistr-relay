package storage_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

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
		for range 1 + rand.IntN([]int{2, 8, 48}[rand.IntN(3)]) {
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
		nostr.Filter{Kinds: []int{first}, Limit: 7},                                    // a single one
		nostr.Filter{Kinds: []int{first, first}},                                       // twice the same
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

// ownDatabase makes a database with the relay's tables and indexes for one test.
func ownDatabase(t *testing.T) *sqlx.DB {
	t.Helper()
	admin, err := sqlx.Open("postgres", testDBURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	var current string
	if err := admin.Get(&current, `SELECT current_database()`); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("kinds_%d", time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	db, err := sqlx.Open("postgres", strings.Replace(testDBURL(t), "/"+current, "/"+name, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := (&postgresql.PostgresBackend{DB: db}).Init(); err != nil {
		t.Fatal(err)
	}
	if err := storage.OptimizeIndexes(db.DB); err != nil {
		t.Fatal(err)
	}
	return db
}

// Whatever the kinds are like, and whatever PostgreSQL believes of them, it does not
// walk back through all events by time, and reads no more than the answer is long.
func TestKindsAreReadByTheirIndex(t *testing.T) {
	// n kinds from 30000 on, the first ones far more often than the last, beside
	// notes that are old and a few very old messages.
	mixed := `CASE WHEN n < 300 THEN 4 WHEN n < 50000 AND n %% 5 = 0 THEN 1 WHEN n %% 3 = 0 THEN 7
		ELSE 30000 + floor(%d * power(('x' || substr(md5(n::text), 1, 6))::bit(24)::int / 16777216.0, 3))::int END`
	for mix, kind := range map[string]string{
		"4 kinds, all busy":        `(ARRAY[1, 4, 7, 30078])[1 + n % 4]`,
		"busy kinds, and old ones": `CASE WHEN n < 3000 THEN 4 WHEN n % 2000 = 0 THEN 1 ELSE (ARRAY[1059, 1059, 30072, 30166])[1 + n % 4] END`,
		"one huge, the rest empty": `1059`,
		"12 kinds":                 fmt.Sprintf(mixed, 9),
		"40 kinds":                 fmt.Sprintf(mixed, 37),
		"150 kinds":                fmt.Sprintf(mixed, 147),
	} {
		db := ownDatabase(t)
		const many = `INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
			SELECT md5($1 || n) || md5(n::text), 'k', $2 + n, %s, '[]', repeat('x', 300), '' FROM generate_series(1, $3::int) n`
		if _, err := db.Exec(fmt.Sprintf(many, kind), "a", 1_700_000_000, 100_000); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`VACUUM ANALYZE event`); err != nil {
			t.Fatal(err)
		}
		// And then a kind comes up of which the statistics know nothing.
		if _, err := db.Exec(fmt.Sprintf(many, `999`), "b", 1_600_000_000, 30_000); err != nil {
			t.Fatal(err)
		}
		empty := make([]int, 50)
		for i := range empty {
			empty[i] = 100 + i
		}
		busy := []int{1, 4, 7, 1059, 30072, 30078, 30166, 999}
		late, middle := nostr.Timestamp(1_700_050_000), nostr.Timestamp(1_700_050_000)
		for what, f := range map[string]nostr.Filter{
			"50 that are not there": {Kinds: empty, Limit: 500},
			"one and an empty one":  {Kinds: []int{4, 100}, Limit: 20},
			"one named twice":       {Kinds: []int{4, 4}, Limit: 20},
			"one":                   {Kinds: []int{4}, Limit: 20},
			"two":                   {Kinds: []int{1, 4}, Limit: 20},
			"two, lately":           {Kinds: []int{1, 4}, Limit: 20, Since: &late},
			"two, until then":       {Kinds: []int{1, 4}, Limit: 20, Until: &middle},
			"an unknown one":        {Kinds: []int{999, 100}, Limit: 20},
			"an unknown one and 4":  {Kinds: []int{999, 4}, Limit: 20},
			"50 empty, one event":   {Kinds: empty, Limit: 1},
			"notes and reactions":   {Kinds: []int{1, 7}, Limit: 1000},
			"all":                   {Kinds: busy, Limit: 1000},
			"all and empty ones":    {Kinds: append(slices.Clone(busy), empty[:42]...), Limit: 1000},
		} {
			query, args, ok := storage.NewestOfKinds(f)
			if !ok {
				t.Fatalf("%s: no query", what)
			}
			var plan string
			if err := db.Get(&plan, `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) `+query, args...); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			var top []struct {
				Plan struct {
					Hit  int `json:"Shared Hit Blocks"`
					Read int `json:"Shared Read Blocks"`
				}
			}
			if err := json.Unmarshal([]byte(plan), &top); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(plan, `"Index Name": "timeidx"`) || strings.Contains(plan, `"Seq Scan"`) {
				t.Errorf("%s, %s: reads events of all kinds", mix, what)
			}
			if !strings.Contains(plan, `"Index Name": "kindtimeidx"`) {
				t.Errorf("%s, %s: does not read kindtimeidx", mix, what)
			}
			most := 60 + 5*len(f.Kinds) + 6*f.Limit
			if slices.Contains(f.Kinds, 999) {
				// A kind it believes empty it may read whole. That ends by itself: after
				// a tenth of the table is new, the statistics are made anew.
				most += 2000
			}
			if pages := top[0].Plan.Hit + top[0].Plan.Read; pages > most {
				t.Errorf("%s, %s: %d pages for %d events, want at most %d", mix, what, pages, f.Limit, most)
			}
		}
	}
}
