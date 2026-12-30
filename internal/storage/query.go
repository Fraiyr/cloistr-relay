package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
)

// Reader reads events like PostgresBackend.QueryEvents, but tells khatru when
// the connection breaks off between rows. The library's own loop just stops
// there, and a part of the events then looks like all of them.
type Reader struct {
	db      *sqlx.DB
	sql     *postgresql.PostgresBackend
	backend *postgresql.PostgresBackend
}

// NewReader returns a Reader on db's pool, with db's limits.
func NewReader(db *postgresql.PostgresBackend) *Reader {
	// The library does not export the SQL it builds for a filter, so a backend
	// whose driver only writes down what it is asked to run supplies it. That
	// keeps one definition of what a filter means.
	return &Reader{db: db.DB, backend: db, sql: &postgresql.PostgresBackend{
		DB:                sqlx.NewDb(sql.OpenDB(recorder{}), "postgres"),
		QueryLimit:        db.QueryLimit,
		QueryIDsLimit:     db.QueryIDsLimit,
		QueryAuthorsLimit: db.QueryAuthorsLimit,
		QueryKindsLimit:   db.QueryKindsLimit,
		QueryTagsLimit:    db.QueryTagsLimit,
	}}
}

// QueryEvents streams the stored events matching filter, newest first.
func (r *Reader) QueryEvents(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	query, args, err := r.build(ctx, filter)
	if errors.Is(err, postgresql.EmptyTagSet) { // one of no values: nothing matches
		ch := make(chan *nostr.Event)
		close(ch)
		return ch, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query events: %w", err)
	}
	ch := make(chan *nostr.Event)
	go func() {
		defer close(ch)
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var evt nostr.Event
			var createdAt int64
			if err := rows.Scan(&evt.ID, &evt.PubKey, &createdAt, &evt.Kind, &evt.Tags, &evt.Content, &evt.Sig); err != nil {
				khatru.FailRead(ctx, fmt.Errorf("read event row: %w", err))
				return
			}
			evt.CreatedAt = nostr.Timestamp(createdAt)
			select {
			case ch <- &evt:
			case <-ctx.Done():
				return
			}
		}
		if err := rows.Err(); err != nil {
			khatru.FailRead(ctx, fmt.Errorf("read events: %w", err))
		}
	}()
	return ch, nil
}

// CountEvents counts the stored events matching filter.
func (r *Reader) CountEvents(ctx context.Context, filter nostr.Filter) (int64, error) {
	n, err := r.backend.CountEvents(ctx, filter)
	if errors.Is(err, postgresql.EmptyTagSet) {
		return 0, nil
	}
	return n, err
}

func (r *Reader) build(ctx context.Context, filter nostr.Filter) (string, []any, error) {
	var got recorded
	ch, err := r.sql.QueryEvents(context.WithValue(ctx, recordKey{}, &got), filter)
	if err != nil {
		return "", nil, err
	}
	for range ch { // it has no rows; this only waits for it to end
	}
	if got.query == "" {
		return "", nil, errors.New("no SQL was built for the filter")
	}
	return got.query, got.args, nil
}

type recordKey struct{}

type recorded struct {
	query string
	args  []any
}

// recorder is a database that runs nothing: it notes each query in the
// recorded value of the query's context and answers with no rows.
type recorder struct{}

func (recorder) Connect(context.Context) (driver.Conn, error) { return recorder{}, nil }
func (recorder) Driver() driver.Driver                        { return recorder{} }
func (recorder) Open(string) (driver.Conn, error)             { return recorder{}, nil }
func (recorder) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (recorder) Begin() (driver.Tx, error)                    { return nil, driver.ErrSkip }
func (recorder) Close() error                                 { return nil }
func (recorder) Columns() []string                            { return nil }
func (recorder) Next([]driver.Value) error                    { return io.EOF }

func (recorder) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if got, ok := ctx.Value(recordKey{}).(*recorded); ok {
		got.query = query
		for _, arg := range args {
			got.args = append(got.args, arg.Value)
		}
	}
	return recorder{}, nil
}
