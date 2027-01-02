package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/fiatjaf/eventstore"
	"github.com/fiatjaf/khatru"
	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/commitgate"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/groups"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/logging"
)

// maxDeletionNames is the most events one deletion may name. Our apps name far
// fewer; it bounds what one message can make the database do.
const maxDeletionNames = 1000

var (
	errTooManyNames   = fmt.Errorf("invalid: a deletion can name at most %d events", maxDeletionNames)
	errDeletionFailed = errors.New("error: could not delete, nothing was changed; try again")
	// errListKept is for a deletion that is stored and waits: see deleteWaiting.
	errListKept = errors.New("blocked: not deleted yet: this list counts until the new owner of the group signs one; it is deleted then")
)

// WireDeletion registers a DeletionRequest hook that handles a NIP-09 deletion
// in ONE transaction on db: find the named events, delete them, tombstone them,
// store the deletion, commit. after runs, in order, once the commit has landed.
//
// khatru's own way is a lookup, a delete and a tombstone per named event, each
// write its own commit, before the write checks, and with the deletion stored
// last: fifty names took 34 s on production, a client that gave up left it half
// done, and a failed lookup was passed over in silence.
func WireDeletion(r *khatru.Relay, db *sql.DB, after ...func(context.Context, *nostr.Event) error) {
	r.DeletionRequest = append(r.DeletionRequest, func(ctx context.Context, evt *nostr.Event) error {
		err := StoreDeletion(ctx, db, evt)
		if err == nil || err == eventstore.ErrDupEvent || err == errTooManyNames || err == errListKept {
			return err
		}
		log.Printf("deletion %s failed, nothing changed: %v", logging.EventID(evt), err)
		return errDeletionFailed
	})
	r.DeletionRequest = append(r.DeletionRequest, after...)
}

// named is what a deletion asks for, as far as it is the author's to ask.
type named struct {
	ids       []string
	kinds     []int32  // of addresses whose d tag is not empty
	dValues   []string // "d:<value>" of those
	bareKinds []int32  // of addresses without a d value

	all map[string]bool // every name, also those passed over
}

func idName(id string) string { return "e " + id }

func (a address) name() string { return fmt.Sprintf("a %d:%s", a.kind, a.d) }

// target is an event that a name asks to delete.
type target struct {
	id   string
	name string
	keep bool // a hand-over, or a list from before one: see groups.IsHandOver, StillCounts

	list  int    // its kind, if it is a list of a group
	group string // and which
}

// outcome tells the author what became of the names, or "" if all are deleted.
func outcome(all map[string]bool, targets []target) string {
	deleted, kept := map[string]bool{}, map[string]bool{}
	for _, t := range targets {
		if t.keep {
			kept[t.name] = true
		} else {
			deleted[t.name] = true
		}
	}
	if len(deleted) == len(all) {
		return ""
	}
	text := fmt.Sprintf("%d of %d deleted", len(deleted), len(all))
	if missing := len(all) - len(deleted) - len(kept); missing > 0 {
		text += fmt.Sprintf(", %d not found or not yours", missing)
	}
	if len(kept) > 0 {
		text += fmt.Sprintf(", %d kept: a group that was handed over stays so", len(kept))
	}
	return text
}

type address struct {
	kind int
	d    string
}

// readNames passes over names that cannot be the author's events.
func readNames(evt *nostr.Event) (named, error) {
	n := named{all: map[string]bool{}}
	total := 0
	for _, tag := range evt.Tags {
		if len(tag) < 2 || (tag[0] != "e" && tag[0] != "a") {
			continue
		}
		if total++; total > maxDeletionNames {
			return n, errTooManyNames
		}
		if tag[0] == "e" {
			n.all[idName(tag[1])] = true
			if nostr.IsValid32ByteHex(tag[1]) {
				n.ids = append(n.ids, tag[1])
			}
			continue
		}
		parts := strings.SplitN(tag[1], ":", 3)
		if len(parts) != 3 || parts[1] != evt.PubKey {
			n.all["a "+tag[1]] = true
			continue
		}
		kind, err := strconv.Atoi(parts[0])
		if err != nil || strings.ContainsRune(parts[2], 0) || !utf8.ValidString(parts[2]) {
			n.all["a "+tag[1]] = true
			continue
		}
		if nostr.IsReplaceableKind(kind) {
			parts[2] = ""
		}
		n.all[address{kind, parts[2]}.name()] = true
		switch {
		case nostr.IsReplaceableKind(kind):
			n.bareKinds = append(n.bareKinds, int32(kind))
		case nostr.IsAddressableKind(kind):
			if parts[2] == "" {
				n.bareKinds = append(n.bareKinds, int32(kind))
			} else {
				n.kinds = append(n.kinds, int32(kind))
				n.dValues = append(n.dValues, "d:"+parts[2])
			}
		}
	}
	return n, nil
}

// StoreDeletion stores the NIP-09 deletion evt and deletes the events it names,
// in one transaction. It honours a commitgate on ctx, as ReplaceEvent does.
//
// Only the author's own events go. Others, unknown ones and other deletions are
// passed over (NIP-09), and so are versions of an address newer than evt and
// hand-overs of a group. The OK says how many names were passed over. An
// unknown event cannot arrive later: khatru looks for a stored deletion by its
// author.
//
// It returns eventstore.ErrDupEvent if evt was stored before. The named events
// are deleted in that case too.
func StoreDeletion(ctx context.Context, db *sql.DB, evt *nostr.Event) error {
	names, err := readNames(evt)
	if err != nil {
		return err
	}
	gate := commitgate.From(ctx)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	targets, err := findTargets(ctx, tx, evt, names)
	if err != nil {
		return fmt.Errorf("find events: %w", err)
	}
	if gate.Abandoned() {
		return ErrReplaceAbandoned
	}
	var ids []string
	for _, t := range targets {
		if !t.keep {
			ids = append(ids, t.id)
		}
	}
	if len(ids) > 0 {
		// In one order, so that two deletions naming the same events wait for
		// each other instead of deadlocking.
		if _, err := tx.ExecContext(ctx, `SELECT 1 FROM event WHERE id = ANY($1) ORDER BY id FOR UPDATE`, pq.Array(ids)); err != nil {
			return fmt.Errorf("lock events: %w", err)
		}
		if gate.Abandoned() {
			return ErrReplaceAbandoned
		}
		if err := deleteAndRemember(ctx, tx, ids); err != nil {
			return fmt.Errorf("delete events: %w", err)
		}
	}
	if gate.Abandoned() {
		return ErrReplaceAbandoned
	}

	tagsj, _ := json.Marshal(evt.Tags)
	res, err := tx.ExecContext(ctx, `INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO NOTHING`,
		evt.ID, evt.PubKey, evt.CreatedAt, evt.Kind, tagsj, evt.Content, evt.Sig)
	if err != nil {
		return fmt.Errorf("store deletion: %w", err)
	}
	if !gate.ClaimCommit() {
		return ErrReplaceAbandoned
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	committed = true
	if len(ids) == 0 && slices.ContainsFunc(targets, func(t target) bool { return t.keep && t.list != 0 }) {
		return errListKept // also when it is sent again
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return eventstore.ErrDupEvent
	}
	if text := outcome(names.all, targets); text != "" {
		khatru.Note(ctx, text)
	}
	return nil
}

// noteSigned writes down that evt, a list, is signed by an owner who got the group
// from somebody: see groups.SignedTable. of is groupRecords of its group.
func noteSigned(ctx context.Context, tx *sql.Tx, of []*nostr.Event, evt *nostr.Event) error {
	since, yes, err := groups.SignedSince(ctx, of, evt)
	if err != nil || !yes {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO group_lists_signed VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET since = EXCLUDED.since`, evt.Tags.GetD(), int64(since))
	return err
}

// deleteWaiting deletes the lists of evt's group that their authors have asked to
// delete while they still counted, if evt, a list just stored in tx, has put an end
// to that. It notes that evt is signed.
func deleteWaiting(ctx context.Context, tx *sql.Tx, evt *nostr.Event) error {
	id := evt.Tags.GetD()
	of, signed, err := groupRecords(ctx, tx, id)
	if err != nil {
		return err
	}
	if err := noteSigned(ctx, tx, of, evt); err != nil {
		return fmt.Errorf("note a signed list: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, kind, pubkey FROM event l
		WHERE kind IN (39001, 39002) AND tagvalues && ARRAY['d:' || $1] AND pubkey <> $2 AND EXISTS (
			SELECT 1 FROM event x WHERE x.kind = 5 AND x.pubkey = l.pubkey AND (x.tagvalues && ARRAY['e:' || l.id]
				OR (x.tagvalues && ARRAY['a:' || l.kind || ':' || l.pubkey || ':' || $1] AND x.created_at >= l.created_at)))`, id, evt.PubKey)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	type list struct {
		id, author string
		kind       int
	}
	var asked []list
	for rows.Next() {
		var l list
		if err := rows.Scan(&l.id, &l.kind, &l.author); err != nil {
			return err
		}
		asked = append(asked, l)
	}
	if err := rows.Err(); err != nil || len(asked) == 0 {
		return err
	}
	var ids []string
	for _, l := range asked {
		counts, err := groups.StillCounts(ctx, of, id, l.kind, l.author, signed)
		if err != nil {
			return err
		}
		if !counts {
			ids = append(ids, l.id)
		}
	}
	return deleteAndRemember(ctx, tx, ids)
}

// deleteAndRemember deletes events so that they cannot be stored again.
func deleteAndRemember(ctx context.Context, tx *sql.Tx, ids []string) error {
	_, err := tx.ExecContext(ctx, `
		WITH gone AS (DELETE FROM event WHERE id = ANY($1) RETURNING id, kind)
		INSERT INTO deleted_event (id, kind, deleted_at) SELECT id, kind, $2 FROM gone
		ON CONFLICT (id) DO NOTHING`, pq.Array(ids), time.Now().Unix())
	return err
}

func findTargets(ctx context.Context, tx *sql.Tx, evt *nostr.Event, names named) ([]target, error) {
	var targets []target
	collect := func(nameOf func(id string, kind int, tags nostr.Tags) string, query string, args ...any) error {
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var id string
			var kind int
			var tagsj []byte
			if err := rows.Scan(&id, &kind, &tagsj); err != nil {
				return err
			}
			var tags nostr.Tags
			_ = json.Unmarshal(tagsj, &tags)
			if name := nameOf(id, kind, tags); names.all[name] {
				handOver := groups.IsHandOver(&nostr.Event{Kind: kind, PubKey: evt.PubKey, Tags: tags})
				t := target{id: id, name: name, keep: handOver}
				if kind == groups.KindGroupAdmins || kind == groups.KindGroupMembers {
					t.list, t.group = kind, tags.GetD()
				}
				targets = append(targets, t)
			}
		}
		return rows.Err()
	}
	byAddr := func(_ string, kind int, tags nostr.Tags) string {
		if nostr.IsReplaceableKind(kind) {
			return address{kind, ""}.name()
		}
		return address{kind, tags.GetD()}.name()
	}
	if len(names.ids) > 0 {
		byID := func(id string, _ int, _ nostr.Tags) string { return idName(id) }
		if err := collect(byID, `SELECT id, kind, CASE WHEN kind BETWEEN 39000 AND 39002 THEN tags ELSE '[]' END FROM event WHERE id = ANY($1) AND pubkey = $2 AND kind <> 5`,
			pq.Array(names.ids), evt.PubKey); err != nil {
			return nil, err
		}
	}
	const byAddress = `SELECT id, kind, tags FROM event WHERE pubkey = $1 AND created_at <= $2 AND kind = ANY($3)`
	if len(names.kinds) > 0 {
		if err := collect(byAddr, byAddress+` AND tagvalues && $4`,
			evt.PubKey, evt.CreatedAt, pq.Array(names.kinds), pq.Array(names.dValues)); err != nil {
			return nil, err
		}
	}
	if len(names.bareKinds) > 0 {
		if err := collect(byAddr, byAddress, evt.PubKey, evt.CreatedAt, pq.Array(names.bareKinds)); err != nil {
			return nil, err
		}
	}
	for i, t := range targets {
		if t.list == 0 {
			continue
		}
		of, signed, err := groupRecords(ctx, tx, t.group)
		if err != nil {
			return nil, err
		}
		if targets[i].keep, err = groups.StillCounts(ctx, of, t.group, t.list, evt.PubKey, signed); err != nil {
			return nil, err
		}
		// A list stored before there was a note of it: this is the last moment.
		for _, list := range of {
			if list.ID == t.id {
				if err := noteSigned(ctx, tx, of, list); err != nil {
					return nil, err
				}
			}
		}
	}
	return targets, nil
}

// groupRecords reads the details and lists of the group id, and what is noted in
// groups.SignedTable.
func groupRecords(ctx context.Context, tx *sql.Tx, id string) (records []*nostr.Event, signed nostr.Timestamp, err error) {
	signed = groups.NotSigned
	if err := tx.QueryRowContext(ctx, `SELECT since FROM group_lists_signed WHERE id = $1`, id).Scan((*int64)(&signed)); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, 0, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, pubkey, created_at, kind, tags FROM event WHERE kind IN (39000, 39001, 39002) AND tagvalues && ARRAY['d:' || $1]`, id)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var evt nostr.Event
		var at int64
		if err := rows.Scan(&evt.ID, &evt.PubKey, &at, &evt.Kind, &evt.Tags); err != nil {
			return nil, 0, err
		}
		evt.CreatedAt = nostr.Timestamp(at)
		records = append(records, &evt)
	}
	return records, signed, rows.Err()
}
