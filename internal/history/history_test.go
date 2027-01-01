package history

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/eventstore/postgresql"
	_ "github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

// setup returns a database as a relay from before has it, and its event store.
func setup(t *testing.T) (*sql.DB, *postgresql.PostgresBackend) {
	t.Helper()
	url := testdb.URL(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable")
	db, err := sql.Open("postgres", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`DROP TABLE IF EXISTS event CASCADE`); err != nil {
		t.Fatal(err)
	}
	store := &postgresql.PostgresBackend{DatabaseURL: url}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	t.Cleanup(func() { _, _ = db.Exec(`DROP TABLE IF EXISTS event CASCADE`) })
	return db, store
}

var nextID int

func save(t *testing.T, store *postgresql.PostgresBackend, kind int, daysAgo int, tags ...nostr.Tag) string {
	t.Helper()
	nextID++
	ev := &nostr.Event{ID: fmt.Sprintf("%064x", nextID), PubKey: fmt.Sprintf("%064x", 7), Sig: fmt.Sprintf("%0128x", 1), Kind: kind,
		CreatedAt: nostr.Timestamp(time.Now().AddDate(0, 0, -daysAgo).Unix()), Tags: append(nostr.Tags{}, tags...), Content: "x"}
	if err := store.SaveEvent(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	return ev.ID
}

// The table is not rewritten, what was there counts as arrived now, and what the
// unchanged event store saves gets its own time.
func TestArrivalTimeIsAddedInPlace(t *testing.T) {
	ctx := context.Background()
	db, store := setup(t)
	old := save(t, store, 1, 400)
	file := func() (f int) {
		if err := db.QueryRow(`SELECT pg_relation_filenode('event')`).Scan(&f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	before := file()
	h := New(db)
	for range 2 { // the second time there is nothing to do
		if err := h.addArrivalTime(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if file() != before {
		t.Error("the table was rewritten")
	}
	time.Sleep(50 * time.Millisecond)
	fresh := save(t, store, 1, 400)
	var oldAt, freshAt time.Time
	if err := db.QueryRow(`SELECT (SELECT stored_at FROM event WHERE id = $1), (SELECT stored_at FROM event WHERE id = $2)`, old, fresh).Scan(&oldAt, &freshAt); err != nil {
		t.Fatal(err)
	}
	if time.Since(oldAt) > time.Minute || !freshAt.After(oldAt) {
		t.Errorf("arrived %v and %v, want both now, the second later", oldAt, freshAt)
	}
	got, err := store.QueryEvents(ctx, nostr.Filter{IDs: []string{old, fresh}})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for range got {
		n++
	}
	if n != 2 {
		t.Errorf("read %d events back, want 2", n)
	}
}

// Behind a long read it gives up quickly, so that others are not held up, and
// gets there once the read is over. With the column there it asks for no lock.
func TestArrivalTimeDoesNotHoldOthersUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, store := setup(t)
	save(t, store, 1, 0)
	read := func() *sql.Tx {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`SELECT count(*) FROM event`); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	long := read()
	h := New(db)
	h.retry = 100 * time.Millisecond
	done := make(chan struct{})
	go func() { h.Start(ctx, false); close(done) }()
	time.Sleep(100 * time.Millisecond) // it waits for the lock now
	for range 5 {
		start := time.Now()
		save(t, store, 1, 0)
		if took := time.Since(start); took > 1500*time.Millisecond {
			t.Errorf("a save took %v", took)
		}
	}
	select {
	case <-done:
		t.Fatal("done while the read holds the table")
	default:
	}
	_ = long.Rollback()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("not added after the read was over")
	}
	long = read()
	defer func() { _ = long.Rollback() }()
	if err := h.addArrivalTime(ctx); err != nil {
		t.Errorf("with the column there: %v", err)
	}
}

// A table that stays busy is asked less often, with a warning.
func TestArrivalTimeSlowsDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, _ := setup(t)
	long, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = long.Rollback() }()
	if _, err := long.Exec(`SELECT count(*) FROM event`); err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	h := New(db)
	h.lockTimeout, h.retry, h.retrySlow = 5*time.Millisecond, time.Millisecond, time.Hour
	done := make(chan struct{})
	go func() { h.Start(ctx, false); close(done) }()
	time.Sleep(3 * time.Second)
	cancel()
	<-done // nothing else writes to logged now
	if quick, warned := strings.Count(logged.String(), "trying again"), strings.Count(logged.String(), "WARNING"); quick != quickTries-1 || warned != 1 {
		t.Errorf("%d quick tries and %d warnings, want %d and 1", quick, warned, quickTries-1)
	}
}

// Only public notes, reposts and reactions outside projects would go, and only
// by when they arrived.
func TestReportCountsWhatWouldGo(t *testing.T) {
	ctx := context.Background()
	db, store := setup(t)
	h := New(db)
	if err := h.addArrivalTime(ctx); err != nil {
		t.Fatal(err)
	}
	arrived := func(id string, days int) {
		if _, err := db.Exec(`UPDATE event SET stored_at = now() - make_interval(days => $2) WHERE id = $1`, id, days); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []int{1, 6, 7, 16} {
		arrived(save(t, store, kind, 200), 91)
		arrived(save(t, store, kind, 200), 89)
		arrived(save(t, store, kind, 200, nostr.Tag{"h", "project"}), 91)
	}
	for _, kind := range []int{0, 3, 4, 5, 9, 11, 1059, 1111, 1985, 9735, 10002, 30023, 30078, 31923, 33301, 39000, 54321} {
		arrived(save(t, store, kind, 200), 91)
	}
	if _, err := db.Exec(`UPDATE event SET stored_at = NULL WHERE id = $1`, save(t, store, 1, 200)); err != nil {
		t.Fatal(err)
	}
	r, err := h.Report(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.WouldGo.Events != 4 || r.Authors != 1 || r.IfClaimed.Events != 9 {
		t.Errorf("would go %d of %d authors, by created_at %d; want 4, 1 and 9", r.WouldGo.Events, r.Authors, r.IfClaimed.Events)
	}
	if r.WouldGo.Bytes < 4*300 || r.WouldGo.Bytes > 4*600 || r.TotalBytes <= r.WouldGo.Bytes {
		t.Errorf("bytes %d of %d", r.WouldGo.Bytes, r.TotalBytes)
	}
	if len(r.Kinds) != 21 || r.Kinds[0].Kind != 1 || r.Kinds[0].All.Events != 4 || r.Kinds[0].Arrived.Events != 2 {
		t.Errorf("%d kinds, first %+v", len(r.Kinds), r.Kinds[0])
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM event`).Scan(&n); err != nil || n != 30 {
		t.Errorf("%d events after the report %v, want 30", n, err)
	}
}

// A flood of made-up kinds does not fill the log, and is still counted.
func TestReportNamesTheLargestKinds(t *testing.T) {
	db, store := setup(t)
	h := New(db)
	if err := h.addArrivalTime(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := range mostKinds + 5 {
		save(t, store, 40000+i, 0)
	}
	r, err := h.Report(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if last := r.Kinds[len(r.Kinds)-1]; len(r.Kinds) != mostKinds+1 || last.Kind != -1 || last.All.Events != 5 {
		t.Errorf("%d lines, last %+v", len(r.Kinds), last)
	}
}
