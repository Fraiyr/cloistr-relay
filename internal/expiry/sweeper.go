package expiry

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log"
	"sort"
	"time"

	"github.com/lib/pq"
)

type Config struct {
	DryRun        bool
	Interval      time.Duration
	BatchSize     int
	BatchPause    time.Duration
	GiftWrapGrace time.Duration
}

func DefaultConfig() Config {
	return Config{
		DryRun:        true,
		Interval:      time.Hour,
		BatchSize:     1000,
		BatchPause:    time.Second,
		GiftWrapGrace: 30 * 24 * time.Hour,
	}
}

type KindCount struct {
	Kind  int
	Count int64
}

type SweepResult struct {
	Deleted     int64
	WouldDelete int64
	Counts      []KindCount
	Malformed   int64 // has an expiration tag but no usable (positive) expiry; never swept
	Elapsed     time.Duration
}

type Sweeper struct {
	db   *sql.DB
	cfg  Config
	lead *sql.Conn // holds sweepLockKey while this replica is the one that sweeps
}

func New(db *sql.DB, cfg Config) *Sweeper {
	return &Sweeper{db: db, cfg: cfg}
}

const (
	kindGiftWrap = 1059

	// sweepLockKey is held by the one replica that sweeps.
	sweepLockKey int64 = 0x636C73776570 // "clswep"

	// maxPerPass bounds the ids one pass keeps in memory; the next takes the rest.
	maxPerPass = 200_000
)

// Sweep runs one pass: finds expired events and either logs (dry-run) or
// deletes them in batches. Kind 1059 events get an extended grace period
// so the keeper endpoint (P5b) can serve them to clients catching up on
// gaps in private thread history.
func (s *Sweeper) Sweep(ctx context.Context) (SweepResult, error) {
	start := time.Now()
	nowUnix := start.Unix()
	graceUnix := nowUnix - int64(s.cfg.GiftWrapGrace.Seconds())

	if s.cfg.DryRun {
		return s.dryRun(ctx, nowUnix, graceUnix, start)
	}
	return s.liveRun(ctx, nowUnix, graceUnix, start)
}

func (s *Sweeper) dryRun(ctx context.Context, nowUnix, graceUnix int64, start time.Time) (SweepResult, error) {
	var result SweepResult

	found, err := s.find(ctx, nowUnix, graceUnix)
	if err != nil {
		return result, fmt.Errorf("find expired events: %w", err)
	}
	result.Counts = found.counts
	result.Malformed = found.malformed
	result.WouldDelete = int64(len(found.ids))
	result.Elapsed = time.Since(start)

	log.Printf("expiry-sweeper [dry-run]: %d expired events across %d kinds, %d with no usable expiry (took %v)",
		len(found.ids), len(found.counts), found.malformed, result.Elapsed)
	for _, kc := range found.counts {
		label := "standard"
		if kc.Kind == kindGiftWrap {
			label = fmt.Sprintf("kind 1059 (grace %v)", s.cfg.GiftWrapGrace)
		}
		log.Printf("expiry-sweeper [dry-run]:   kind %d (%s): %d events", kc.Kind, label, kc.Count)
	}

	return result, nil
}

func (s *Sweeper) liveRun(ctx context.Context, nowUnix, graceUnix int64, start time.Time) (SweepResult, error) {
	var result SweepResult

	found, err := s.find(ctx, nowUnix, graceUnix)
	if err != nil {
		return result, fmt.Errorf("find expired events: %w", err)
	}
	result.Counts = found.counts
	result.Malformed = found.malformed

	log.Printf("expiry-sweeper: starting deletion of %d expired events (%d with no usable expiry skipped)", len(found.ids), found.malformed)

	for ids := found.ids; len(ids) > 0 && ctx.Err() == nil; {
		batch := ids[:min(max(s.cfg.BatchSize, 1), len(ids))]
		ids = ids[len(batch):]
		n, err := s.deleteBatch(ctx, nowUnix, graceUnix, batch)
		if err != nil {
			result.Elapsed = time.Since(start)
			return result, fmt.Errorf("delete batch after %d rows: %w", result.Deleted, err)
		}
		result.Deleted += n

		select {
		case <-time.After(s.cfg.BatchPause):
		case <-ctx.Done():
		}
	}

	result.Elapsed = time.Since(start)
	log.Printf("expiry-sweeper: deleted %d events (took %v)", result.Deleted, result.Elapsed)
	return result, nil
}

// expirationTestSQL evaluates cond against x.v, the expiry of event e as the
// relay reads it (handlers.GetExpiration): the first expiration tag whose value
// parses as an int64, whatever later tags say. NULL when there is none.
//
// Tag values are anyone's input, so no cast may fail: up to 18 digits always
// fit bigint. The rare rest (a sign, leading zeros, 19 digits) goes through
// numeric with the sign and zeros stripped and at most 19 digits left, and is
// dropped outside int64, as ParseInt does. OFFSET 0 keeps Postgres from
// repeating the parse for every use of x.v: without the plain-digits branch and
// that, this ran 15 times slower on 170k events.
func expirationTestSQL(cond string) string {
	return `(
	SELECT ` + cond + `
	FROM jsonb_array_elements(e.tags) WITH ORDINALITY AS a(t, n)
	CROSS JOIN LATERAL (
		SELECT CASE
			WHEN a.t->>1 ~ '^[0-9]{1,18}$' THEN (a.t->>1)::bigint
			WHEN a.t->>1 ~ '^[+-]?[0-9]+$' AND length(ltrim(a.t->>1, '+-0')) <= 19 THEN (
				SELECT CASE WHEN m.v BETWEEN -9223372036854775808 AND 9223372036854775807 THEN m.v::bigint END
				FROM (SELECT CASE WHEN left(a.t->>1, 1) = '-' THEN -1 ELSE 1 END
					* ('0' || ltrim(a.t->>1, '+-0'))::numeric AS v) m
			)
		END AS v
		OFFSET 0
	) x
	WHERE a.t->>0 = 'expiration' AND x.v IS NOT NULL
	ORDER BY a.n
	LIMIT 1
)`
}

// sweepableSQL is true for an event the relay already hides
// (handlers.IsExpired), and for kind 1059 only once the grace has passed too.
// $1 is now minus the grace, $2 is now. Deleting anything else would remove
// events readers can still see. The containment check is a cheap first pass.
//
// The details of a group (39000) and its admin list (39001) stay: who owns it and
// who may write is worked out from all that is stored, also what the relay hides
// (groups.ResolveOwner), so removing one could change the owner.
var sweepableSQL = `e.kind NOT IN (39000, 39001) AND e.tags @> '[["expiration"]]' AND ` +
	expirationTestSQL(`x.v > 0 AND x.v < CASE WHEN e.kind = 1059 THEN $1::bigint ELSE $2::bigint END`)

// expired is what one search found.
type expired struct {
	ids       []string // eligible for deletion, at most maxPerPass
	counts    []KindCount
	malformed int64
}

// find searches the events once, for those eligible for deletion and for the
// number whose expiration tags give no usable (positive) expiry.
func (s *Sweeper) find(ctx context.Context, nowUnix, graceUnix int64) (expired, error) {
	var found expired
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return found, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SET LOCAL statement_timeout = '30s'"); err != nil {
		return found, fmt.Errorf("set statement_timeout: %w", err)
	}

	// Most events with an expiry are neither: they are not sent here at all.
	rows, err := tx.QueryContext(ctx, `
		SELECT id, kind, sweepable FROM (
			SELECT e.id, e.kind,
				COALESCE(`+sweepableSQL+`, false) AS sweepable,
				NOT COALESCE(`+expirationTestSQL(`x.v > 0`)+`, false)
					AND EXISTS (SELECT 1 FROM jsonb_array_elements(e.tags) AS t WHERE t->>0 = 'expiration') AS malformed
			FROM event e
			WHERE e.tags @> '[["expiration"]]'
			OFFSET 0
		) f
		WHERE sweepable OR malformed
		ORDER BY sweepable DESC -- malformed ones, which stay, must not use up the limit
		LIMIT $3
	`, graceUnix, nowUnix, maxPerPass)
	if err != nil {
		return found, err
	}
	defer func() { _ = rows.Close() }()

	byKind := map[int]int64{}
	for rows.Next() {
		var id string
		var kind int
		var sweepable bool
		if err := rows.Scan(&id, &kind, &sweepable); err != nil {
			return found, err
		}
		if !sweepable {
			found.malformed++
			continue
		}
		found.ids = append(found.ids, id)
		byKind[kind]++
	}
	if err := rows.Err(); err != nil {
		return found, err
	}
	for kind, n := range byKind {
		found.counts = append(found.counts, KindCount{Kind: kind, Count: n})
	}
	sort.Slice(found.counts, func(i, j int) bool {
		a, b := found.counts[i], found.counts[j]
		return a.Count > b.Count || (a.Count == b.Count && a.Kind < b.Kind)
	})
	return found, nil
}

// deleteBatch removes the events ids in one statement, if they still are what
// find took them for.
func (s *Sweeper) deleteBatch(ctx context.Context, nowUnix, graceUnix int64, ids []string) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SET LOCAL statement_timeout = '30s'"); err != nil {
		return 0, fmt.Errorf("set statement_timeout: %w", err)
	}

	res, err := tx.ExecContext(ctx, `DELETE FROM event e WHERE e.id = ANY($3) AND `+sweepableSQL,
		graceUnix, nowUnix, pq.Array(ids))
	if err != nil {
		return 0, err
	}

	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

// leads says whether this replica is the one that sweeps. It becomes that by
// taking a lock, which it keeps for as long as its connection lives; when the
// replica goes, another takes over at its next pass.
func (s *Sweeper) leads(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if s.lead != nil {
		if _, err := s.lead.ExecContext(ctx, "SELECT 1"); err == nil {
			return true, nil
		}
		s.resign()
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	s.lead = conn
	var got bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", sweepLockKey).Scan(&got); err != nil || !got {
		s.resign()
		return false, err
	}
	return true, nil
}

// resign closes the connection that holds the lock. It must not go back to the
// pool, where it would keep the lock with nobody sweeping.
func (s *Sweeper) resign() {
	if s.lead == nil {
		return
	}
	if err := s.lead.Raw(func(any) error { return driver.ErrBadConn }); err != nil && !errors.Is(err, driver.ErrBadConn) && !errors.Is(err, sql.ErrConnDone) {
		log.Printf("expiry-sweeper: closing the lock connection: %v", err)
	}
	_ = s.lead.Close()
	s.lead = nil
}

// pass sweeps if this replica is the one that does.
func (s *Sweeper) pass(ctx context.Context) {
	leads, err := s.leads(ctx)
	if err == nil && !leads {
		log.Println("expiry-sweeper: another replica sweeps")
		return
	}
	if err == nil {
		_, err = s.Sweep(ctx)
	}
	if err != nil {
		log.Printf("expiry-sweeper: error: %v", err)
	}
}

// Start runs the sweep loop until ctx is cancelled. It logs each pass.
func (s *Sweeper) Start(ctx context.Context) {
	log.Printf("expiry-sweeper: started (dry_run=%v interval=%v batch=%d gift_wrap_grace=%v)",
		s.cfg.DryRun, s.cfg.Interval, s.cfg.BatchSize, s.cfg.GiftWrapGrace)
	defer s.resign()

	if ctx.Err() == nil {
		s.pass(ctx)
	}

	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.pass(ctx)
		case <-ctx.Done():
			log.Println("expiry-sweeper: stopped")
			return
		}
	}
}
