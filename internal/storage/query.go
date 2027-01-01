package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readbudget"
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
		QueryLimit:        math.MaxInt32, // QueryEvents sees to db's; see readBatch
		QueryIDsLimit:     db.QueryIDsLimit,
		QueryAuthorsLimit: db.QueryAuthorsLimit,
		QueryKindsLimit:   db.QueryKindsLimit,
		QueryTagsLimit:    db.QueryTagsLimit,
	}}
}

// A read holds a database connection only while a batch comes in, never while a
// client takes it: a few slow clients would otherwise hold the whole pool. How
// large a batch may be is up to readbudget.
const (
	batchTime = 15 * time.Second
	// readOn is how many events a batch looks through at most to find the next
	// ones the client may have, when it met some it may not.
	readOn = 500
)

// readOnTime is for all batches of a read together, from when it has met an event
// the client may not have. Otherwise a stranger could make the relay go through
// somebody's whole mailbox for nothing. The time a client takes does not count.
var readOnTime = 15 * time.Second

// QueryEvents reads the stored events matching filter, newest first, a batch at
// a time. What the client must not get (khatru.Hidden) does not count for the
// limit.
func (r *Reader) QueryEvents(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	if filter.Limit < 1 || filter.Limit > r.backend.QueryLimit {
		filter.Limit = r.backend.QueryLimit
	}
	left := filter.Limit
	began := time.Now()
	share, batch, more, err := r.takeBatch(ctx, filter, nil)
	spent := time.Since(began)
	if err != nil {
		return nil, err
	}
	ch := make(chan *nostr.Event)
	go func() {
		defer close(ch)
		defer func() { share.Release() }()
		var last []string // ids sent whose second is the last one sent
		metAny := false
		for {
			met := false
			for _, evt := range batch {
				if khatru.Hidden(ctx, evt) {
					met = true
					continue
				}
				select {
				case ch <- evt:
				case <-ctx.Done():
					return
				}
				if left--; left == 0 {
					return
				}
			}
			if !more {
				return
			}
			// The next batch starts in the second this one ended in.
			metAny = metAny || met
			if met {
				filter.Limit = max(left, min(4*filter.Limit, readOn))
			} else {
				filter.Limit = left
			}
			end := batch[len(batch)-1].CreatedAt
			if filter.Until == nil || *filter.Until != end {
				last = nil
			}
			for _, evt := range batch {
				if evt.CreatedAt == end {
					last = append(last, evt.ID)
				}
			}
			filter.Until = &end
			share.Release()
			began, batchCtx, done := time.Now(), ctx, func() {}
			if metAny {
				batchCtx, done = context.WithTimeout(ctx, readOnTime-spent)
			}
			next, events, others, err := r.takeBatch(batchCtx, filter, last)
			done()
			spent += time.Since(began)
			if err != nil {
				khatru.FailRead(ctx, err)
				return
			}
			share, batch, more = next, events, others
		}
	}()
	return ch, nil
}

// takeBatch is readBatch with the memory for it, which the caller releases once
// the batch has been passed on.
func (r *Reader) takeBatch(ctx context.Context, filter nostr.Filter, skip []string) (*readbudget.Share, []*nostr.Event, bool, error) {
	var share *readbudget.Share
	var err error
	if khatru.IsLookup(ctx) {
		share = readbudget.Pod.TakeNow()
	} else if share, err = readbudget.Pod.Take(ctx); err != nil {
		return nil, nil, false, err
	}
	batch, more, err := r.readBatch(ctx, filter, skip, share.Limit)
	if err != nil {
		share.Release()
		return nil, nil, false, err
	}
	size := 0
	for _, evt := range batch {
		size += eventSize(evt)
	}
	share.Set(size)
	return share, batch, more, nil
}

func eventSize(evt *nostr.Event) int {
	size := len(evt.Content)
	for _, tag := range evt.Tags { // see readBatch
		size += 24
		for _, value := range tag {
			size += 24 + len(value)
		}
	}
	return size
}

// readBatch reads the first events matching filter that are not in skip, up to
// most bytes but at least one. more says that others may follow.
func (r *Reader) readBatch(ctx context.Context, filter nostr.Filter, skip []string, most int) (batch []*nostr.Event, more bool, err error) {
	limit := filter.Limit
	filter.Limit += len(skip)
	query, args, err := r.build(ctx, filter)
	if errors.Is(err, postgresql.EmptyTagSet) { // one of no values: nothing matches
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	// The database cuts the batch: what is left unread at the end of a query
	// comes over the connection all the same. An event counts for what it takes in
	// memory here: a tag and each of its values cost some 24 bytes beside their
	// text, so many short ones take far more than they look. In the text of tags
	// a value has two quotes and a tag one bracket.
	n := len(args)
	query = fmt.Sprintf(`SELECT id, pubkey, created_at, kind, tags, content, sig, total FROM (
			SELECT q.*, count(*) OVER () AS total,
				row_number() OVER newest AS place,
				sum(octet_length(content) + octet_length(tag_text)
					+ 12 * (octet_length(tag_text) - octet_length(replace(tag_text, '"', '')))
					+ 24 * (octet_length(tag_text) - octet_length(replace(tag_text, '[', '')))) OVER newest AS size
			FROM (%s) q, LATERAL (SELECT q.tags::text AS tag_text OFFSET 0) t WHERE NOT (id = ANY($%d::text[]))
			WINDOW newest AS (ORDER BY created_at DESC, id ROWS UNBOUNDED PRECEDING)
		) sized WHERE place = 1 OR size <= $%d ORDER BY place`, query, n+1, n+2)
	if skip == nil {
		skip = []string{}
	}
	args = append(args, pq.Array(skip), most)

	ctx, cancel := context.WithTimeout(ctx, batchTime)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("query events: %w", err)
	}
	defer func() { _ = rows.Close() }()
	total := 0
	for rows.Next() {
		var evt nostr.Event
		var createdAt int64
		if err := rows.Scan(&evt.ID, &evt.PubKey, &createdAt, &evt.Kind, &evt.Tags, &evt.Content, &evt.Sig, &total); err != nil {
			return nil, false, fmt.Errorf("read event row: %w", err)
		}
		evt.CreatedAt = nostr.Timestamp(createdAt)
		batch = append(batch, &evt)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("read events: %w", err)
	}
	// More than limit come if some of skip have been deleted meanwhile.
	if len(batch) >= limit {
		return batch[:limit], true, nil
	}
	return batch, len(batch) < total, nil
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
