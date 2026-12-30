package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
)

// flaky is a database that sends rows and then ends as told.
type flaky struct {
	recorder
	rows  int
	total int64
	end   error
	query *string
	args  *int
}

func (f *flaky) Connect(context.Context) (driver.Conn, error) { return f, nil }
func (f *flaky) Columns() []string {
	return strings.Split("id pubkey created_at kind tags content sig total", " ")
}
func (f *flaky) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	*f.query, *f.args = q, len(args)
	return &flaky{rows: f.rows, total: int64(f.rows), end: f.end}, nil
}
func (f *flaky) Next(dest []driver.Value) error {
	if f.rows == 0 {
		return f.end
	}
	f.rows--
	copy(dest, []driver.Value{"id", "pk", int64(7), int64(1), []byte(`[["d","x"]]`), "hi", "sig", f.total})
	return nil
}

func reader(rows int, end error) (*Reader, *string, *int) {
	query, args := new(string), new(int)
	db := sqlx.NewDb(sql.OpenDB(&flaky{rows: rows, end: end, query: query, args: args}), "postgres")
	return NewReader(&postgresql.PostgresBackend{DB: db, QueryLimit: 1000, QueryIDsLimit: 1, QueryAuthorsLimit: 5, QueryKindsLimit: 5, QueryTagsLimit: 5}), query, args
}

func TestReaderRunsTheLibrarysQuery(t *testing.T) {
	r, query, args := reader(2, io.EOF)
	ch, err := r.QueryEvents(context.Background(), nostr.Filter{Kinds: []int{1, 2}, Tags: nostr.TagMap{"d": {"x"}}, Limit: 9})
	if err != nil {
		t.Fatal(err)
	}
	var got []*nostr.Event
	for evt := range ch {
		got = append(got, evt)
	}
	if len(got) != 2 || got[0].Content != "hi" || got[0].CreatedAt != 7 || got[0].Tags.GetD() != "x" {
		t.Errorf("events %v", got)
	}
	// Two kinds, one tag value, one limit, and the ids to skip and the size of a batch.
	if !strings.Contains(*query, "kind IN ($1,$2)") || !strings.Contains(*query, "ORDER BY created_at DESC") || *args != 6 {
		t.Errorf("ran %q with %d arguments", *query, *args)
	}
}

// A connection that breaks between rows must not look like the end of them, and
// the rows before it are not sent: half an answer is of no use.
func TestReaderReportsABrokenConnection(t *testing.T) {
	for _, tc := range []struct {
		end  error
		want string
	}{{io.EOF, "EVENT EVENT EOSE"}, {errors.New("connection reset by peer"), "CLOSED"}} {
		r, _, _ := reader(2, tc.end)
		relay := khatru.NewRelay()
		relay.QueryEvents = append(relay.QueryEvents, r.QueryEvents)
		srv := httptest.NewServer(relay)
		conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte(`["REQ","s",{"kinds":[1]}]`)); err != nil {
			t.Fatal(err)
		}
		var got []string
		for last := ""; last != "EOSE" && last != "CLOSED"; {
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, data, err := conn.ReadMessage()
			if err != nil {
				t.Fatal(err)
			}
			last = strings.Split(string(data), `"`)[1]
			got = append(got, last)
		}
		if s := strings.Join(got, " "); s != tc.want {
			t.Errorf("after %v: %q, want %s", tc.end, s, tc.want)
		}
		_ = conn.Close()
		srv.Close()
	}
}

func TestReaderPassesOnARefusedFilter(t *testing.T) {
	r, _, _ := reader(0, io.EOF)
	if _, err := r.QueryEvents(context.Background(), nostr.Filter{IDs: []string{"a", "b"}}); !errors.Is(err, postgresql.TooManyIDs) {
		t.Errorf("error %v", err)
	}
}

// "#e":[] asks for one of no values: nothing matches it. That is an answer, not
// a failure, and must not cost the client the other filters of the same REQ.
func TestAnEmptyTagListMatchesNothing(t *testing.T) {
	r, query, _ := reader(2, io.EOF)
	none := nostr.Filter{Kinds: []int{1}, Tags: nostr.TagMap{"e": {}}}
	ch, err := r.QueryEvents(context.Background(), none)
	if err != nil {
		t.Fatal(err)
	}
	for evt := range ch {
		t.Errorf("matched %v", evt)
	}
	if n, err := r.CountEvents(context.Background(), none); n != 0 || err != nil {
		t.Errorf("counted %d, %v", n, err)
	}
	if *query != "" {
		t.Errorf("the database was asked %q", *query)
	}
}
