package groups

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"
)

// Lists is who is in a group by its admin and its member list. It is written down
// with every list, hand-over and deletion, in the transaction that stores it, and
// not worked out later: people replace and delete the events that it follows from.
// Of each person one 39000 is kept, one 39001 and one 39002, so those that are there
// do not tell when somebody got a group back, nor who was taken out by a list that
// is gone.
//
// From one change to the next nobody gets in but whom a list names that is signed
// then, by somebody who may. In doubt fewer are in. docs/reference.md has all cases.
type Lists struct {
	// Owner is who has the group. The events do not tell it when a creator has
	// deleted the details, until they sign new ones.
	Owner string `json:"owner"`
	// Since is when today's owner got the group, notTransferred if they created it.
	Since nostr.Timestamp `json:"since"`
	// HandedOver: that owner has signed neither list yet. Those of the one before
	// are in force as they stood then.
	HandedOver bool `json:"handed_over,omitempty"`
	Admins     List `json:"admins"`
	Members    List `json:"members"`
}

// List is the last list that counted, and who is still in by it: fewer than it names
// once it was deleted, or its author may not write it any more.
type List struct {
	ID     string          `json:"id"`
	At     nostr.Timestamp `json:"at"`
	People []string        `json:"people"`
}

// Keeps says whether the list with this id has to stay although its author wants to
// delete it: a new owner works from it until they have signed one. See
// storage.StoreDeletion.
func (l *Lists) Keeps(id string) bool {
	return l != nil && l.HandedOver && (id == l.Admins.ID || id == l.Members.ID)
}

// maxGroupID is how many characters the id of a group may have. It is the key of the
// tables here, and a key has to fit into a page of its index (2704 bytes).
const maxGroupID = 200

// tooLong says that the group id is not written down. One may have been stored
// before RejectExternalMetadata refused them.
func tooLong(id string) bool { return utf8.RuneCountInString(id) > maxGroupID }

// EnsureLists creates the table for Lists and fills it in for the groups that are
// not in it. Those handed over before have only what the new owner has signed.
//
// Anybody can make a group, so none of them may keep the relay from starting: one
// that cannot be written down is passed over. See Private.unwritten for who may read
// it then.
func EnsureLists(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS group_lists (id text PRIMARY KEY, lists jsonb NOT NULL);
		CREATE TABLE IF NOT EXISTS private_project (id text PRIMARY KEY)`); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT tag ->> 1 FROM event, jsonb_array_elements(tags) tag
		WHERE kind = ANY('{39000,39001,39002}') AND tag ->> 0 = 'd' AND tag ->> 1 <> '' AND NOT EXISTS (SELECT 1 FROM group_lists WHERE id = tag ->> 1)`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	long := 0
	for _, id := range ids {
		if tooLong(id) {
			long++
			continue
		}
		if _, err := writeDown(ctx, db, id); err != nil {
			if gone := db.PingContext(ctx); gone != nil {
				return gone
			}
			log.Printf("groups: who is in one of them could not be written down, passed over: %v", err)
		}
	}
	if long > 0 {
		log.Printf("groups: %d with an id of more than %d characters, passed over", long, maxGroupID)
	}
	return nil
}

// writeDown writes down who is in the group id by what is stored now.
func writeDown(ctx context.Context, db *sql.DB, id string) (*Lists, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := LockGroups(ctx, tx, id); err != nil {
		return nil, err
	}
	lists, err := UpdateLists(ctx, tx, id, nil)
	if err != nil {
		return nil, err
	}
	return lists, tx.Commit()
}

// groupLockClass is beside storage's own advisory locks.
const groupLockClass = 0x67726f75 // "grou"

// LockGroups makes changes of the groups ids wait for each other until tx ends. It
// comes before the events are read that are to change.
func LockGroups(ctx context.Context, tx *sql.Tx, ids ...string) error {
	slices.Sort(ids) // one order, or two deletions could wait for each other
	for _, id := range slices.Compact(ids) {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, groupLockClass, id); err != nil {
			return fmt.Errorf("group lock: %w", err)
		}
	}
	return nil
}

// UpdateLists writes down who is in the group id after evt was stored in tx, or nil
// after a deletion, and that it is private if evt says so. The group is locked. It is
// called with nil before a change too: a pod of an older version may have stored
// something without writing it down, and the change may take that away. Of a group
// that is tooLong it writes nothing, and its events can still be deleted.
func UpdateLists(ctx context.Context, tx *sql.Tx, id string, evt *nostr.Event) (*Lists, error) {
	before, recs, err := readLists(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	now, err := before.after(ctx, recs, id, evt)
	if err != nil {
		return nil, err
	}
	if tooLong(id) {
		return now, nil
	}
	state, err := json.Marshal(now)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO group_lists VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET lists = EXCLUDED.lists`, id, state); err != nil {
		return nil, err
	}
	if evt != nil && evt.Kind == KindGroupMetadata && marked(evt, "private") {
		_, err = tx.ExecContext(ctx, `INSERT INTO private_project VALUES ($1) ON CONFLICT DO NOTHING`, id)
	}
	return now, err
}

func readLists(ctx context.Context, tx *sql.Tx, id string) (*Lists, records, error) {
	var lists *Lists
	var state []byte
	switch err := tx.QueryRowContext(ctx, `SELECT lists FROM group_lists WHERE id = $1`, id).Scan(&state); {
	case err == nil:
		lists = &Lists{}
		if err := json.Unmarshal(state, lists); err != nil {
			return nil, nil, err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return nil, nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, pubkey, created_at, kind, tags FROM event WHERE kind IN (39000, 39001, 39002) AND tagvalues && ARRAY['d:' || $1]`, id)
	if err != nil {
		return nil, nil, err
	}
	recs, err := scanRecords(rows)
	return lists, slices.DeleteFunc(recs, func(evt *nostr.Event) bool { return evt.Tags.GetD() != id }), err
}

func scanRecords(rows *sql.Rows) (recs records, err error) {
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var evt nostr.Event
		var at int64
		if err := rows.Scan(&evt.ID, &evt.PubKey, &at, &evt.Kind, &evt.Tags); err != nil {
			return nil, err
		}
		evt.CreatedAt = nostr.Timestamp(at)
		recs = append(recs, &evt)
	}
	return recs, rows.Err()
}

// after returns who is in the group id once evt is stored: nil after a deletion, or
// to take in what a pod of an older version has stored without writing it down. l is
// what was written down, nil if nothing, and recs what is stored now.
func (l *Lists) after(ctx context.Context, recs records, id string, evt *nostr.Event) (*Lists, error) {
	owner, since, err := l.ownerSince(ctx, recs, id)
	if err != nil {
		return nil, err
	}
	now := Lists{Owner: owner, Since: since}
	switch {
	case l != nil && l.Since == since:
		now = *l
		now.Owner = owner
	case l != nil && evt != nil && IsHandOver(evt) && evt.CreatedAt == since && getTagValue(evt, "transfer-to") == owner:
		// In this moment, and never later, the events tell since when the one who
		// hands over had the group: who gave it to them cannot have replaced that.
		// Two hand-overs without a list between them end what the first one signed.
		if gotIt(recs, evt) == l.Since && !l.HandedOver {
			now = *l
			now.Owner, now.Since, now.HandedOver = owner, since, true
		}
	}
	return ptr(now.with(recs, owner, since, evt)), nil
}

// ownerSince is resolveOwnerSince, and who was written down where that finds nobody.
func (l *Lists) ownerSince(ctx context.Context, recs records, id string) (string, nostr.Timestamp, error) {
	owner, since, err := resolveOwnerSince(ctx, recs, id)
	if err == nil && l != nil && nostr.IsValidPublicKey(l.Owner) && (owner == "" || strings.HasPrefix("prefix:"+l.Owner, owner)) {
		return l.Owner, l.Since, nil
	}
	return owner, since, err
}

func ptr[T any](v T) *T { return &v }

// gotIt returns when the author of handOver had got the group.
func gotIt(recs records, handOver *nostr.Event) nostr.Timestamp {
	got := notTransferred
	for _, evt := range recs.ofKind(KindGroupMetadata) {
		if evt.PubKey != handOver.PubKey && evt.CreatedAt < handOver.CreatedAt && evt.CreatedAt > got && getTagValue(evt, "transfer-to") == handOver.PubKey {
			got = evt.CreatedAt
		}
	}
	return got
}

// with takes in the lists that count under owner, who has the group since.
func (l Lists) with(recs records, owner string, since nostr.Timestamp, stored *nostr.Event) Lists {
	admins := latestEventFrom(recs.ofKind(KindGroupAdmins), owner, since)
	var may []*nostr.Event
	for _, evt := range recs.ofKind(KindGroupMembers) {
		if evt.CreatedAt > since && (evt.PubKey == owner || mayWriteMembers(admins, evt.PubKey)) {
			may = append(may, evt)
		}
	}
	members := newestOf(may)
	if l.HandedOver {
		if admins == nil && members == nil {
			return l
		}
		l = Lists{Owner: l.Owner, Since: l.Since} // for good, also if they delete it again
	}
	l.Admins, l.Members = l.Admins.now(admins, stored), l.Members.now(members, stored)
	return l
}

// now is who is in by list, the one that counts now, nil for none: all it names if
// it is the one just stored or newer than what was written down; otherwise only who
// was in before too.
func (l List) now(list, stored *nostr.Event) List {
	var named []string
	if list != nil {
		for _, tag := range list.Tags {
			if len(tag) > 1 && tag[0] == "p" && tag[1] != "" {
				named = append(named, tag[1])
			}
		}
		if stored != nil && list.ID == stored.ID || l.ID == "" || list.ID != l.ID && list.CreatedAt > l.At {
			return List{ID: list.ID, At: list.CreatedAt, People: named}
		}
	}
	in := map[string]bool{}
	for _, person := range named {
		in[person] = true
	}
	l.People = slices.DeleteFunc(slices.Clone(l.People), func(person string) bool { return !in[person] })
	return l
}

// newestOf returns the newest of events, nil if there are none.
func newestOf(events []*nostr.Event) (newest *nostr.Event) {
	for _, evt := range events {
		if newest == nil || evt.CreatedAt > newest.CreatedAt || evt.CreatedAt == newest.CreatedAt && evt.ID > newest.ID {
			newest = evt
		}
	}
	return newest
}

// allLists reads what is written down of the groups ids, or of all if that is nil.
func allLists(ctx context.Context, tx *sql.Tx, ids []string) (map[string]*Lists, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, lists FROM group_lists WHERE $1::text[] IS NULL OR id = ANY($1)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	all := map[string]*Lists{}
	for rows.Next() {
		var id string
		var state []byte
		if err := rows.Scan(&id, &state); err != nil {
			return nil, err
		}
		lists := &Lists{}
		if err := json.Unmarshal(state, lists); err != nil {
			log.Printf("groups: who is in one of them cannot be read: %v", err)
			continue // as if it were not written down
		}
		all[id] = lists
	}
	return all, rows.Err()
}
