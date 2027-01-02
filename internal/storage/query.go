package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readbudget"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readturns"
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
	// readOn is how many events a batch looks through at most to find the next
	// ones the client may have, when it met some it may not.
	readOn = 500
)

// The end of a whole read, all its batches together: what the database may take,
// and how many events may be looked at. Otherwise a stranger could make the relay
// go through somebody's whole mailbox for nothing. It holds for every read and the
// client is told the same each time, or it would tell that something was hidden.
// The time a client takes does not count.
var (
	readTime = 15 * time.Second
	readMost = 20_000
)

// QueryEvents reads the stored events matching filter, newest first, a batch at
// a time. What the client must not get (khatru.Hidden) does not count for the
// limit.
func (r *Reader) QueryEvents(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	if filter.Limit < 1 || filter.Limit > r.backend.QueryLimit {
		filter.Limit = r.backend.QueryLimit
	}
	left := filter.Limit
	looked, spent := 0, time.Duration(0)
	share, batch, more, err := r.takeBatch(ctx, filter, nil, &spent)
	if err != nil {
		return nil, err
	}
	ch := make(chan *nostr.Event)
	go func() {
		defer close(ch)
		defer func() { share.Release() }()
		var last []string // ids sent whose second is the last one sent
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
			if looked += len(batch); looked >= readMost {
				khatru.FailRead(ctx, fmt.Errorf("read events: %d looked at: %w", looked, context.DeadlineExceeded))
				return
			}
			if met {
				filter.Limit = max(left, min(4*filter.Limit, readOn))
			} else {
				filter.Limit = left
			}
			// The next batch starts in the second this one ended in.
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
			next, events, others, err := r.takeBatch(ctx, filter, last, &spent)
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
// the batch has been passed on. spent is what the database took for the whole read;
// waiting for memory or for a turn does not count.
func (r *Reader) takeBatch(ctx context.Context, filter nostr.Filter, skip []string, spent *time.Duration) (*readbudget.Share, []*nostr.Event, bool, error) {
	// The turn comes first: whoever waits for one must not hold memory meanwhile, or
	// a crowd that reads nothing yet would use up everybody's. Both are given back
	// whatever happens, a panic too: otherwise the address would have one turn and
	// some memory less until the relay is restarted.
	var share *readbudget.Share
	var err error
	done := func() {}
	if khatru.IsLookup(ctx) {
		share = readbudget.Pod.TakeNow()
	} else {
		if done, err = readturns.Pod.Take(ctx); err != nil {
			return nil, nil, false, err
		}
		defer done()
		if share, err = readbudget.Pod.Take(ctx); err != nil {
			return nil, nil, false, err
		}
	}
	kept := false
	defer func() {
		if !kept {
			share.Release()
		}
	}()
	began := time.Now()
	ctx, cancel := context.WithTimeout(ctx, readTime-*spent)
	defer cancel()
	batch, more, err := r.readBatch(ctx, filter, skip, share.Limit)
	done()
	*spent += time.Since(began)
	if err != nil {
		return nil, nil, false, err
	}
	size := 0
	for _, evt := range batch {
		size += eventSize(evt)
	}
	share.Set(size)
	kept = true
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
	done, err := readturns.Pod.Take(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	ctx, cancel := context.WithTimeout(ctx, readTime)
	defer cancel()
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
	if query, args, ok := newestOfKinds(filter); ok {
		return query, args, nil
	}
	return got.query, got.args, nil
}

// newestOfKinds is the library's query for a filter that names kinds and nothing
// else but a time. For that PostgreSQL likes to walk back through all events by
// time until it has enough, and where the kinds are rare or old it walks through
// everything stored since: 15 s and more.
//
// This must not depend on what PostgreSQL believes about the kinds, for that is
// wrong whenever it matters. So it looks up, kind by kind, the seconds of the newest
// events, and then the events of just those seconds. "= ANY" of one kind and the
// order by kind keep it from using the index on time for the first (with "= 4" it
// would know that the order by kind is none), and there is no range in the second
// that it could misjudge. TestKindsAreReadByTheirIndex holds it to
// that. The kinds are numbers, so they can stand in the text.
func newestOfKinds(filter nostr.Filter) (query string, args []any, ok bool) {
	if len(filter.IDs)+len(filter.Authors)+len(filter.Tags) > 0 || filter.Search != "" {
		return "", nil, false
	}
	// The columns are 32 bits wide. What lies outside matches nothing, or limits
	// nothing.
	var each []string
	seen := map[int]bool{}
	for _, kind := range filter.Kinds {
		if int64(kind) < math.MinInt32 || int64(kind) > math.MaxInt32 || seen[kind] {
			continue
		}
		seen[kind] = true
		each = append(each, fmt.Sprintf(`(SELECT kind, created_at FROM event WHERE kind = ANY('{%d}'::int[])
				AND created_at >= $1 AND created_at <= $2 ORDER BY kind, created_at DESC LIMIT $3)`, kind))
	}
	since, until := int64(math.MinInt32), int64(math.MaxInt32)
	if filter.Since != nil {
		since = max(since, int64(*filter.Since))
	}
	if filter.Until != nil {
		until = min(until, int64(*filter.Until))
	}
	if len(each) == 0 || since > math.MaxInt32 || until < math.MinInt32 {
		return "", nil, false
	}
	return `WITH newest AS MATERIALIZED (
			SELECT DISTINCT kind, created_at FROM (
				SELECT kind, created_at FROM (` + strings.Join(each, " UNION ALL ") + `) of_each
				ORDER BY created_at DESC FETCH FIRST $3 ROWS WITH TIES
			) of_all
		)
		SELECT e.id, e.pubkey, e.created_at, e.kind, e.tags, e.content, e.sig
		FROM newest n JOIN event e ON e.kind = n.kind AND e.created_at = n.created_at
		ORDER BY e.created_at DESC, e.id LIMIT $3`, []any{since, until, filter.Limit}, true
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
