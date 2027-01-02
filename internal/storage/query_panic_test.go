package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readbudget"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readturns"
)

// broken is a database whose rows cannot be read without a panic.
type broken struct{ recorder }

func (b broken) Connect(context.Context) (driver.Conn, error) { return b, nil }
func (b broken) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	panic("a row that breaks the reader")
}

// A panic in a read must not keep the turn of its address, nor its memory.
func TestAPanicGivesTheTurnBack(t *testing.T) {
	most, wait, client := readturns.Pod.Most, readturns.Pod.Wait, readturns.Pod.Client
	readturns.Pod.Most, readturns.Pod.Wait = 1, 50*time.Millisecond
	readturns.Pod.Client = func(context.Context) (string, any) { return "one address", 1 }
	defer func() {
		readturns.Pod.Most, readturns.Pod.Wait, readturns.Pod.Client = most, wait, client
	}()
	r := NewReader(&postgresql.PostgresBackend{DB: sqlx.NewDb(sql.OpenDB(broken{}), "postgres"), QueryLimit: 10, QueryKindsLimit: 5})
	used := readbudget.Pod.Used()
	for what, read := range map[string]func(){
		"read":  func() { _, _ = r.QueryEvents(context.Background(), nostr.Filter{Kinds: []int{1}}) },
		"count": func() { _, _ = r.CountEvents(context.Background(), nostr.Filter{Kinds: []int{1}}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic, so this shows nothing", what)
				}
			}()
			read()
		}()
		done, err := readturns.Pod.Take(context.Background())
		if err != nil {
			t.Fatalf("after a panic in a %s the address has no turn left: %v", what, err)
		}
		done()
	}
	if now := readbudget.Pod.Used(); now != used {
		t.Errorf("%d bytes are still taken", now-used)
	}
}
