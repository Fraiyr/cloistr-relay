package storage_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// A long answer is read in batches: each event comes once and in order, also
// where a second has events in two batches, and none of it holds a database
// connection while the client has yet to take it.
func TestALongReadHoldsNoConnection(t *testing.T) {
	w := newWritePath(t, 0)
	db := sqlx.NewDb(w.admin, "postgres")
	add := func(i int, at int64, size int) string {
		id := fmt.Sprintf("%064x", i)
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, 'pk', $2, 1, '[]', $3, 'sig')`,
			id, at, strings.Repeat("x", size)); err != nil {
			t.Fatal(err)
		}
		return id
	}
	// Newest first, as they are to come: 3 of 700 KB in seconds of their own, 8
	// of 300 KB in one second, one larger than a batch, one small.
	var want []string
	for i := range 3 {
		want = append(want, add(i, int64(5000-i), 700_000))
	}
	for i := range 8 {
		want = append(want, add(100+i, 4000, 300_000))
	}
	want = append(want, add(200, 3000, 2_000_000), add(201, 2000, 10))

	backend := &postgresql.PostgresBackend{DB: db, QueryLimit: 100, QueryIDsLimit: 5, QueryAuthorsLimit: 5, QueryKindsLimit: 5, QueryTagsLimit: 5}
	for _, limit := range []int{0, 13, 12, 6, 4, 1} {
		n := limit
		if n == 0 {
			n = len(want)
		}
		ch, err := storage.NewReader(backend).QueryEvents(context.Background(), nostr.Filter{Kinds: []int{1}, Limit: limit})
		if err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); db.Stats().InUse > 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("limit %d: %d connections in use before anything was taken", limit, db.Stats().InUse)
			}
		}
		var got []string
		for evt := range ch {
			got = append(got, evt.ID)
		}
		if fmt.Sprint(got) != fmt.Sprint(want[:n]) {
			t.Errorf("limit %d: got %v", limit, got)
		}
	}
}
