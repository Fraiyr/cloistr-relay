package expiry

import (
	"context"
	"fmt"
	"testing"
	"time"
)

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
