// Package leader lets one replica do what must not be done by several.
package leader

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log"
	"time"
)

// Leader is one replica's claim to a job. It is not safe for concurrent use.
type Leader struct {
	db   *sql.DB
	key  int64
	conn *sql.Conn // holds the lock while this replica leads
}

// New returns a claim to the job that key, an advisory lock, stands for.
func New(db *sql.DB, key int64) *Leader { return &Leader{db: db, key: key} }

// Leads says whether this replica is the one that does the job. It becomes that
// by taking the lock, which it keeps for as long as its connection lives; when
// the replica goes, another takes over at its next call.
func (l *Leader) Leads(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if l.conn != nil {
		if _, err := l.conn.ExecContext(ctx, "SELECT 1"); err == nil {
			return true, nil
		}
		l.Resign()
	}
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	l.conn = conn
	var got bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", l.key).Scan(&got); err != nil || !got {
		l.Resign()
		return false, err
	}
	return true, nil
}

// Resign closes the connection that holds the lock. It must not go back to the
// pool, where it would keep the lock with nobody doing the job.
func (l *Leader) Resign() {
	if l.conn == nil {
		return
	}
	if err := l.conn.Raw(func(any) error { return driver.ErrBadConn }); err != nil && !errors.Is(err, driver.ErrBadConn) && !errors.Is(err, sql.ErrConnDone) {
		log.Printf("leader: closing the lock connection: %v", err)
	}
	_ = l.conn.Close()
	l.conn = nil
}
