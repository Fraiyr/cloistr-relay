package leader

import (
	"context"
	"database/sql"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

// One replica leads. Another takes over when it goes, and a broken connection
// leaves neither nobody nor two.
func TestOneReplicaLeads(t *testing.T) {
	ctx := context.Background()
	open := func() *sql.DB {
		db, err := sql.Open("postgres", testdb.URL(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	const key = 0x6C6561647473 // not a real job's
	dbB := open()
	a, b := New(open(), key), New(dbB, key)
	t.Cleanup(a.Resign)
	t.Cleanup(b.Resign)

	check := func(when string, l *Leader, want bool) {
		t.Helper()
		if got, err := l.Leads(ctx); err != nil || got != want {
			t.Errorf("%s: leads = %v %v, want %v", when, got, err, want)
		}
	}
	check("first", a, true)
	check("second", b, false)
	check("first again", a, true)
	check("second again", b, false)

	var pid int
	if err := a.conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := dbB.Exec("SELECT pg_terminate_backend($1)", pid); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	check("after the first one's connection broke", b, true)
	check("the first, back", a, false)
	b.Resign()
	check("after the second went", a, true)
}
