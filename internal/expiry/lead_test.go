package expiry

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// One replica sweeps. Another takes over when it goes, and a broken connection
// leaves neither nobody nor two.
func TestOneReplicaSweeps(t *testing.T) {
	ctx := context.Background()
	dbA, dbB := testDB(t), testDB(t)
	defer func() { _ = dbA.Close() }()
	defer func() { _ = dbB.Close() }()
	a, b := New(dbA, Config{}), New(dbB, Config{})
	defer a.resign()
	defer b.resign()

	check := func(when string, s *Sweeper, want bool) {
		t.Helper()
		if got, err := s.leads(ctx); err != nil || got != want {
			t.Errorf("%s: leads = %v %v, want %v", when, got, err, want)
		}
	}
	check("first", a, true)
	check("second", b, false)
	check("first again", a, true)
	check("second again", b, false)

	var pid int
	if err := a.lead.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := dbB.Exec("SELECT pg_terminate_backend($1)", pid); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	check("after the first one's connection broke", b, true)
	check("the first, back", a, false)
	b.resign()
	check("after the second went", a, true)
}

// The details and admins of a group stay, also expired ones: they say who owns it
// and who may write.
func TestSweep_KeepsGroupDetails(t *testing.T) {
	db := testDB(t)
	defer func() { _ = db.Close() }()
	setupEventTable(t, db)
	past := fmt.Sprint(time.Now().Unix() - 3600)
	insertEvent(t, db, "details", 39000, 1, past)
	insertEvent(t, db, "admins", 39001, 1, past)
	insertEvent(t, db, "members", 39002, 1, past)

	res, err := New(db, Config{BatchSize: 10, BatchPause: time.Millisecond}).Sweep(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 1 || res.Malformed != 0 {
		t.Errorf("deleted %d, malformed %d, want 1 and 0", res.Deleted, res.Malformed)
	}
	if !eventExists(t, db, "details") || !eventExists(t, db, "admins") || eventExists(t, db, "members") {
		t.Error("want the details and admins kept and the members gone")
	}
}
