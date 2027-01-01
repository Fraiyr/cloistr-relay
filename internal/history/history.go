// Package history knows how long events have been here, and reports what would
// go if old ones did. It deletes nothing.
package history

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/lib/pq"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/leader"
)

// FreeDays is how long everybody's events are to be kept at least.
const FreeDays = 90

const (
	reportLockKey int64 = 0x636C68697374 // "clhist"
	firstReport         = 10 * time.Minute
	reportEvery         = 24 * time.Hour
	quickTries          = 20 // to add the column, before taking it slowly
	mostKinds           = 40 // anyone can store any kind, so a report names the largest
)

// ageableSQL is true for an event e that may ever go by age: a public note,
// repost or reaction outside a project. Everything else never does, kinds nobody
// has thought of included. The tag check also keeps some that only mention "h".
const ageableSQL = `(CASE WHEN e.kind IN (1, 6, 7, 16) THEN NOT e.tags @> '[["h"]]' ELSE false END)`

// History records arrival times and reports on them.
type History struct {
	db          *sql.DB
	lead        *leader.Leader
	lockTimeout time.Duration
	retry       time.Duration // between the first quickTries
	retrySlow   time.Duration // after them
}

// New returns a History of the events in db.
func New(db *sql.DB) *History {
	return &History{db: db, lead: leader.New(db, reportLockKey), lockTimeout: 500 * time.Millisecond, retry: 30 * time.Second, retrySlow: 10 * time.Minute}
}

// Start adds the arrival time and then, if asked to, reports once a day, from
// one replica, until ctx ends.
func (h *History) Start(ctx context.Context, report bool) {
	defer h.lead.Resign()
	// Each try may hold up saves for as long as lockTimeout, so a table that stays
	// busy is not asked often.
	wait := h.retry
	for try := 1; ; try++ {
		err := h.addArrivalTime(ctx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		if try == quickTries {
			wait = h.retrySlow
			log.Printf("WARNING: history: arrival time not added after %d tries, from now on every %v: %v", try, wait, err)
		} else {
			log.Printf("history: arrival time not added yet, trying again in %v: %v", wait, err)
		}
		if !sleep(ctx, wait) {
			return
		}
	}
	if !report {
		return
	}
	for wait := firstReport; sleep(ctx, wait); wait = reportEvery {
		leads, err := h.lead.Leads(ctx)
		if err == nil && leads {
			var r Report
			if r, err = h.Report(ctx); err == nil {
				r.log()
			}
		}
		if err != nil {
			log.Printf("history: no report: %v", err)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// addArrivalTime adds the column stored_at, which says when this relay got the
// event. Events from before count as having arrived when it is added.
//
// The default is worked out once and kept beside the table, which is not
// rewritten, so the lock on it is held for a moment only. But everybody's reads
// and writes queue behind a lock that is WAITED for, here behind any long read.
// So it waits very briefly and is tried again, and is not asked for at all when
// the column is there.
func (h *History) addArrivalTime(ctx context.Context) error {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var there bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'event' AND column_name = 'stored_at')`).Scan(&there); err != nil {
		return err
	}
	if there {
		return nil
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = %d`, h.lockTimeout.Milliseconds())); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE event ADD COLUMN IF NOT EXISTS stored_at timestamptz DEFAULT now()`); err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "55P03" {
			return errors.New("the event table is in use")
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	log.Println("history: every event now has an arrival time")
	return nil
}

// Size is a number of events and the bytes they take without indexes.
type Size struct{ Events, Bytes int64 }

// KindReport is what is stored of one kind.
type KindReport struct {
	Kind    int // -1: all kinds beyond the largest
	All     Size
	Claimed Size // made more than FreeDays ago, as their authors say
	Arrived Size // here for more than FreeDays
}

// Report is what is stored, and what would go by age if that were on and nobody
// had a plan.
type Report struct {
	Kinds      []KindReport // largest first
	WouldGo    Size         // here for more than FreeDays
	IfClaimed  Size         // the same by created_at: what it may come to
	Authors    int64        // of WouldGo
	TotalBytes int64        // the table with its indexes
	Took       time.Duration
}

// Report reads every event once, without what is stored out of line.
func (h *History) Report(ctx context.Context) (Report, error) {
	var r Report
	start := time.Now()
	tx, err := h.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return r, err
	}
	defer func() { _ = tx.Rollback() }()
	// One worker, and not for long: nobody waits for this.
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout = '60s'; SET LOCAL max_parallel_workers_per_gather = 0`); err != nil {
		return r, err
	}
	rows, err := tx.QueryContext(ctx, `
		WITH e AS (
			SELECT e.kind, e.pubkey, `+ageableSQL+` AS ageable,
				pg_column_size(e.id) + pg_column_size(e.pubkey) + pg_column_size(e.sig) + pg_column_size(e.tags)
					+ pg_column_size(e.content) + pg_column_size(e.tagvalues) + 40 AS size,
				to_timestamp(e.created_at) < now() - make_interval(days => $1) AS claimed,
				COALESCE(e.stored_at < now() - make_interval(days => $1), false) AS arrived
			FROM event e
		)
		SELECT GROUPING(kind), COALESCE(kind, 0),
			count(*), COALESCE(sum(size), 0),
			count(*) FILTER (WHERE claimed), COALESCE(sum(size) FILTER (WHERE claimed), 0),
			count(*) FILTER (WHERE arrived), COALESCE(sum(size) FILTER (WHERE arrived), 0),
			count(*) FILTER (WHERE ageable AND arrived), COALESCE(sum(size) FILTER (WHERE ageable AND arrived), 0),
			count(*) FILTER (WHERE ageable AND claimed), COALESCE(sum(size) FILTER (WHERE ageable AND claimed), 0),
			count(DISTINCT pubkey) FILTER (WHERE ageable AND arrived)
		FROM e GROUP BY GROUPING SETS ((kind), ())
		ORDER BY 1, 4 DESC, 2`, FreeDays)
	if err != nil {
		return r, err
	}
	defer func() { _ = rows.Close() }()
	rest := KindReport{Kind: -1}
	for rows.Next() {
		var total int
		var k KindReport
		var wouldGo, claimed Size
		var authors int64
		if err := rows.Scan(&total, &k.Kind, &k.All.Events, &k.All.Bytes, &k.Claimed.Events, &k.Claimed.Bytes, &k.Arrived.Events, &k.Arrived.Bytes,
			&wouldGo.Events, &wouldGo.Bytes, &claimed.Events, &claimed.Bytes, &authors); err != nil {
			return r, err
		}
		switch {
		case total == 1:
			r.WouldGo, r.IfClaimed, r.Authors = wouldGo, claimed, authors
		case len(r.Kinds) < mostKinds:
			r.Kinds = append(r.Kinds, k)
		default:
			rest.All.add(k.All)
			rest.Claimed.add(k.Claimed)
			rest.Arrived.add(k.Arrived)
		}
	}
	if err := rows.Err(); err != nil {
		return r, err
	}
	if rest.All.Events > 0 {
		r.Kinds = append(r.Kinds, rest)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_total_relation_size('event')`).Scan(&r.TotalBytes); err != nil {
		return r, err
	}
	r.Took = time.Since(start)
	return r, nil
}

func (s *Size) add(o Size) { s.Events += o.Events; s.Bytes += o.Bytes }

func (r Report) log() {
	log.Printf("history report (nothing is deleted): by age %d events, %d bytes, of %d authors would go if nobody had a plan; %d events, %d bytes if created_at counted; table with indexes %d bytes (took %v)",
		r.WouldGo.Events, r.WouldGo.Bytes, r.Authors, r.IfClaimed.Events, r.IfClaimed.Bytes, r.TotalBytes, r.Took.Round(time.Millisecond))
	for _, k := range r.Kinds {
		name := fmt.Sprint(k.Kind)
		if k.Kind == -1 {
			name = "others"
		}
		log.Printf("history report:   kind %s: %d events, %d bytes; made over %d days ago: %d, %d bytes; here longer than that: %d, %d bytes",
			name, k.All.Events, k.All.Bytes, FreeDays, k.Claimed.Events, k.Claimed.Bytes, k.Arrived.Events, k.Arrived.Bytes)
	}
}
