package storage_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readbudget"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// A long answer is read in batches: each event comes once and in order, also
// where a second has events in two batches, and none of it holds a database
// connection while the client has yet to take it.
func TestALongReadHoldsNoConnection(t *testing.T) {
	w := newWritePath(t, 0)
	db := w.admin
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

	backend := batchBackend(w)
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

// A batch is measured by what it takes in memory: repeated characters are
// stored compressed to almost nothing.
func TestABatchCountsUncompressedTags(t *testing.T) {
	w := newWritePath(t, 0)
	for i := range 20 {
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, 'pk', $2, 1, jsonb_build_array(jsonb_build_array('title', repeat('x', 400000))), '', 'sig')`,
			fmt.Sprintf("%064x", i), 1000+i); err != nil {
			t.Fatal(err)
		}
	}
	var stored int
	if err := w.admin.QueryRow(`SELECT max(pg_column_size(tags)) FROM event`).Scan(&stored); err != nil || stored > 50_000 {
		t.Fatalf("control: tags are not compressed: %d %v", stored, err)
	}
	n, err := storage.NewReader(batchBackend(w)).FirstBatch(nostr.Filter{Kinds: []int{1}, Limit: 20})
	if err != nil || n != 2 {
		t.Errorf("first batch has %d events of 400 KB, want 2 (%v)", n, err)
	}
}

// Many short tags take several times their text in memory.
func TestABatchCountsWhatTagsCost(t *testing.T) {
	w := newWritePath(t, 0)
	for i := range 10 { // 50 KB of text each, 370 KB in memory
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
			SELECT $1, 'pk', $2, 1, jsonb_agg(jsonb_build_array('a', 'a')), '', 'sig' FROM generate_series(1, 5000)`,
			fmt.Sprintf("%064x", i), 1000+i); err != nil {
			t.Fatal(err)
		}
	}
	n, err := storage.NewReader(batchBackend(w)).FirstBatch(nostr.Filter{Kinds: []int{1}, Limit: 10})
	if err != nil || n != 2 {
		t.Errorf("first batch has %d events, want 2 (%v)", n, err)
	}
}

// Events deleted between two batches do not let a read pass its limit.
func TestALongReadKeepsItsLimit(t *testing.T) {
	w := newWritePath(t, 0)
	for i := range 12 {
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, 'pk', 1000, 1, '[]', $2, 'sig')`,
			fmt.Sprintf("%064x", i), strings.Repeat("x", 300_000)); err != nil {
			t.Fatal(err)
		}
	}
	ch, err := storage.NewReader(batchBackend(w)).QueryEvents(context.Background(), nostr.Filter{Kinds: []int{1}, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	first := (<-ch).ID // the batch has three; the next is read once all are taken
	if _, err := w.admin.Exec(`DELETE FROM event WHERE id = ANY($1)`, pq.Array([]string{first, fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2)})); err != nil {
		t.Fatal(err)
	}
	n := 1
	for range ch {
		n++
	}
	if n != 5 {
		t.Errorf("%d events, want 5", n)
	}
}

func batchBackend(w *writePath) *postgresql.PostgresBackend {
	return &postgresql.PostgresBackend{DB: sqlx.NewDb(w.admin, "postgres"), QueryLimit: 100, QueryIDsLimit: 5, QueryAuthorsLimit: 5, QueryKindsLimit: 5, QueryTagsLimit: 5}
}

// With a pool of two connections, a client that opens 25 long reads and takes
// nothing leaves both free: another client is answered, and a save goes through.
func TestASlowClientLeavesThePoolFree(t *testing.T) {
	w := newWritePath(t, 0)
	for i := range 60 {
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, 'pk', $2, 1, '[]', $3, 'sig')`,
			fmt.Sprintf("%064x", i), 1000+i, strings.Repeat("x", 300_000)); err != nil {
			t.Fatal(err)
		}
	}
	w.admin.SetMaxOpenConns(2)
	rl := khatru.NewRelay()
	rl.WriteWait = time.Hour // the slow client is not cut off, so it holds what it can
	rl.QueryEvents = append(rl.QueryEvents, storage.NewReader(batchBackend(w)).QueryEvents)
	srv := httptest.NewServer(rl)
	t.Cleanup(srv.Close)
	dial := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws://"+srv.Listener.Addr().String(), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	slow := dial()
	for i := range 25 {
		if err := slow.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`["REQ","s%d",{"kinds":[1]}]`, i))); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(2 * time.Second) // until its reads stand still

	other := dial()
	if err := other.WriteMessage(websocket.TextMessage, []byte(`["REQ","o",{"kinds":[2]}]`)); err != nil {
		t.Fatal(err)
	}
	_ = other.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, got, err := other.ReadMessage(); err != nil || !strings.Contains(string(got), "EOSE") {
		t.Errorf("another client: %s %v", got, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := w.admin.ExecContext(ctx, `INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ('new', 'pk', 1, 2, '[]', '', 'sig')`); err != nil {
		t.Errorf("a save: %v", err)
	}
	if n := w.admin.Stats().InUse; n != 0 {
		t.Errorf("%d connections still in use", n)
	}
}

// What a read has in memory counts for the pod until it is passed on, or until
// the client leaves.
func TestAReadGivesItsMemoryBack(t *testing.T) {
	w := newWritePath(t, 0)
	for i := range 10 {
		if _, err := w.admin.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, 'pk', $2, 1, '[]', $3, 'sig')`,
			fmt.Sprintf("%064x", i), 1000+i, strings.Repeat("x", 300_000)); err != nil {
			t.Fatal(err)
		}
	}
	used := func(want int, when string) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); readbudget.Pod.Used() != want; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d bytes in use, want %d", when, readbudget.Pod.Used(), want)
			}
		}
	}
	used(0, "before")
	reader := storage.NewReader(batchBackend(w))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := reader.QueryEvents(ctx, nostr.Filter{Kinds: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	used(900_000, "first batch, nothing taken")
	n := 0
	for range ch {
		n++
	}
	if n != 10 {
		t.Errorf("%d events, want 10", n)
	}
	used(0, "all taken")
	if _, err := reader.QueryEvents(ctx, nostr.Filter{Kinds: []int{1}}); err != nil {
		t.Fatal(err)
	}
	used(900_000, "second read")
	cancel()
	used(0, "client gone")
}
