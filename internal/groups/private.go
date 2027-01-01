package groups

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"
)

// Private keeps projects marked private for their members: the owner, the
// admins in the owner's list, and everybody in the member list that counts.
//
// It is for projects whose details and lists people sign, as on our relay.
// Wire does the same for groups that the relay itself keeps.
//
// Who does not know a project's id learns nothing of it. Who knows the id can
// find out that it is private: what they write into it does not come back to
// another key.
type Private struct {
	db *sql.DB

	// onChange is called when somebody may have lost access.
	onChange func()

	loading sync.Mutex // one load at a time
	asking  sync.Mutex
	next    *loadRun // the one that has not begun yet

	mu       sync.RWMutex
	projects map[string]map[string]bool // of each private project, who may read; nil: nobody
	keys     map[string][]string        // of each private project, who signed its details and lists
	events   map[string][]string        // of each event in one, the projects, also once deleted
	noted    map[string]time.Time       // when an event was added that a running load may miss
}

const (
	privateRefresh = time.Minute
	privateRetry   = 5 * time.Second
	privateTimeout = 20 * time.Second
)

// EnsurePrivateTables creates what Private remembers: which projects were
// marked private, since only the word "public" opens one again, and which events
// belong to them, since a deletion still names its event when that is gone.
func EnsurePrivateTables(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS private_project (id text PRIMARY KEY);
		CREATE TABLE IF NOT EXISTS private_event (id text NOT NULL, project text NOT NULL, PRIMARY KEY (id, project))`)
	if err != nil {
		return fmt.Errorf("create private project tables: %w", err)
	}
	return nil
}

// LoadPrivate reads which projects are private. The relay must not serve
// without it. onChange is called when somebody may have lost access.
func LoadPrivate(ctx context.Context, db *sql.DB, onChange func()) (*Private, error) {
	p := &Private{db: db, onChange: onChange, noted: map[string]time.Time{}}
	return p, p.load(ctx)
}

// loadRun is a load that several callers wait for.
type loadRun struct {
	done chan struct{}
	err  error
}

// reload is a load that begins after the call. Calls that come while another load
// runs share the next one, or many lists at once would each wait for their own.
func (p *Private) reload() error {
	p.asking.Lock()
	run := p.next
	if run == nil {
		run = &loadRun{done: make(chan struct{})}
		p.next = run
		go func() {
			defer close(run.done)
			p.loading.Lock()
			defer p.loading.Unlock()
			p.asking.Lock()
			p.next = nil
			p.asking.Unlock()
			run.err = p.loadLocked(context.Background())
		}()
	}
	p.asking.Unlock()
	<-run.done
	return run.err
}

// Register makes r serve private projects to their members only. Call it after
// the handlers that count are registered, and before the event budget.
//
// It adds nothing to the hooks that store: khatru takes any function there for the
// store itself, and with a write-ahead log it is the only one.
func (p *Private) Register(r *khatru.Relay) {
	r.HideEvent = append(r.HideEvent, func(ctx context.Context, evt *nostr.Event) bool {
		return p.Hides(khatru.GetAuthed(ctx), evt)
	})
	r.PreventBroadcast = append(r.PreventBroadcast, func(ws *khatru.WebSocket, evt *nostr.Event) bool {
		return p.Hides(ws.AuthedPublicKey, evt)
	})
	for i, count := range r.CountEvents {
		r.CountEvents[i] = func(ctx context.Context, filter nostr.Filter) (int64, error) {
			n, err := count(ctx, filter)
			if err != nil {
				return n, err
			}
			hidden, err := p.countHidden(ctx, khatru.GetAuthed(ctx), filter)
			return max(n-hidden, 0), err
		}
	}
	// The same for every project, or the question itself would tell.
	r.RejectFilter = append(r.RejectFilter, func(ctx context.Context, filter nostr.Filter) (bool, string) {
		if khatru.GetAuthed(ctx) == "" && asksForProjects(filter) {
			khatru.RequestAuthOnce(ctx)
		}
		return false, ""
	})
	// What is hidden cannot be left out of a search's count: the difference would
	// tell which words private events hold.
	r.RejectCountFilter = append(r.RejectCountFilter, func(_ context.Context, filter nostr.Filter) (bool, string) {
		return filter.Search != "", "unsupported: a search cannot be counted"
	})
	r.OnBroadcast = append(r.OnBroadcast, p.Note)
}

// Run keeps p up to date until ctx ends: another pod may have stored a list and
// its message got lost.
func (p *Private) Run(ctx context.Context) {
	wait := privateRefresh
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = privateRefresh
		if err := p.load(ctx); err != nil {
			log.Printf("private projects: lists not read, the last known ones stay: %v", err)
			wait = privateRetry
		}
	}
}

// Note takes in an event that was just stored, here or on another pod, before
// anybody is sent it.
func (p *Private) Note(evt *nostr.Event) {
	if nostr.IsEphemeralKind(evt.Kind) {
		return
	}
	p.mu.RLock()
	ids := p.named(evt)
	p.mu.RUnlock()
	if evt.Kind == KindGroupMetadata && marked(evt, "private") && !slices.Contains(ids, evt.Tags.GetD()) {
		ids = append(ids, evt.Tags.GetD())
	}
	if len(ids) == 0 {
		return // public projects and everything else
	}
	p.remember(evt, ids)
	switch evt.Kind {
	case KindGroupMetadata, KindGroupAdmins, KindGroupMembers, nostr.KindDeletion: // which may name a list
		if err := p.reload(); err != nil {
			log.Printf("private projects: lists not read after a change: %v", err)
			p.closeUnread(ids)
		}
	}
}

func (p *Private) remember(evt *nostr.Event, ids []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range ids {
		if slices.Contains(p.events[evt.ID], id) {
			continue
		}
		p.events[evt.ID] = append(p.events[evt.ID], id)
		p.noted[evt.ID] = time.Now()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), privateTimeout)
			defer cancel()
			if _, err := p.db.ExecContext(ctx, `INSERT INTO private_event VALUES ($1, $2) ON CONFLICT DO NOTHING`, evt.ID, id); err != nil {
				log.Printf("private projects: an event was not noted: %v", err) // the next load does it
			}
		}()
	}
}

// closeUnread shuts projects that are or become private: who may read them now is
// not known.
func (p *Private) closeUnread(ids []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range ids {
		p.projects[id] = nil
	}
}

// Hides says whether evt must not be given to reader, "" for one not signed in.
// With several private projects, reader has to be in all of them.
func (p *Private) Hides(reader string, evt *nostr.Event) bool {
	if reader != "" && evt.PubKey == reader {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.projects) == 0 {
		return false
	}
	return slices.ContainsFunc(p.named(evt), func(id string) bool { return !p.projects[id][reader] })
}

// pointing are the kinds that say what somebody did to another event.
var pointing = []int{nostr.KindDeletion, nostr.KindRepost, nostr.KindReaction, nostr.KindGenericRepost, nostr.KindComment, nostr.KindLabel, nostr.KindZap}

// named returns the private projects that evt belongs to, by its own tags or
// because it points at an event in one. The caller holds mu.
func (p *Private) named(evt *nostr.Event) (ids []string) {
	add := func(id string) {
		if _, private := p.projects[id]; private && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, tag := range evt.Tags {
		if len(tag) < 2 {
			continue
		}
		switch tag[0] {
		case "h":
			add(tag[1])
		case "d":
			if isMetadataKind(evt.Kind) {
				add(tag[1])
			}
		case "a", "A":
			if parts := strings.SplitN(tag[1], ":", 3); len(parts) == 3 && slices.Contains(metadataKindNames, parts[0]) {
				add(parts[2])
			}
		case "e", "E":
			if slices.Contains(pointing, evt.Kind) {
				for _, id := range p.events[tag[1]] {
					add(id)
				}
			}
		}
	}
	return ids
}

var metadataKindNames = []string{"39000", "39001", "39002", "39003"}

func asksForProjects(filter nostr.Filter) bool {
	return len(filter.Tags["h"]) > 0 || len(filter.Tags["d"])+len(filter.Tags["p"]) > 0 && slices.ContainsFunc(filter.Kinds, isMetadataKind)
}

// countHidden counts the events matching filter that reader must not get.
func (p *Private) countHidden(ctx context.Context, reader string, filter nostr.Filter) (int64, error) {
	var tags []string
	p.mu.RLock()
	for id, members := range p.projects {
		if !members[reader] {
			tags = append(tags, "h:"+id, "d:"+id)
			for _, key := range p.keys[id] {
				for _, kind := range metadataKindNames {
					address := kind + ":" + key + ":" + id
					tags = append(tags, "a:"+address, "A:"+address)
				}
			}
		}
	}
	for evt, projects := range p.events {
		if slices.ContainsFunc(projects, func(id string) bool { return !p.projects[id][reader] }) {
			tags = append(tags, "e:"+evt, "E:"+evt)
		}
	}
	p.mu.RUnlock()
	if len(tags) == 0 {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	query := `SELECT id, pubkey, created_at, kind, tags FROM event WHERE tagvalues && $1`
	args := []any{pq.Array(tags)}
	if len(filter.Kinds) > 0 {
		args = append(args, pq.Array(filter.Kinds))
		query += fmt.Sprintf(" AND kind = ANY($%d)", len(args))
	}
	if len(filter.Authors) > 0 {
		args = append(args, pq.Array(filter.Authors))
		query += fmt.Sprintf(" AND pubkey = ANY($%d)", len(args))
	}
	events, err := p.read(ctx, query, args...)
	n := int64(0)
	for _, evt := range events {
		if filter.Matches(evt) && p.Hides(reader, evt) {
			n++
		}
	}
	return n, err
}

func (p *Private) read(ctx context.Context, query string, args ...any) ([]*nostr.Event, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var events []*nostr.Event
	for rows.Next() {
		var evt nostr.Event
		var at int64
		if err := rows.Scan(&evt.ID, &evt.PubKey, &at, &evt.Kind, &evt.Tags); err != nil {
			return nil, err
		}
		evt.CreatedAt = nostr.Timestamp(at)
		events = append(events, &evt)
	}
	return events, rows.Err()
}

// records are the details and lists of one project, read whole before.
type records []*nostr.Event

// QueryEvents serves the owner rules in resolve.go.
func (r records) QueryEvents(_ context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	ch := make(chan *nostr.Event, len(r))
	for _, evt := range r {
		if filter.Matches(evt) {
			ch <- evt
		}
	}
	close(ch)
	return ch, nil
}

func (r records) ofKind(kind int) (events []*nostr.Event) {
	for _, evt := range r {
		if evt.Kind == kind {
			events = append(events, evt)
		}
	}
	return events
}

// load reads everything anew and takes it over whole, or not at all.
func (p *Private) load(ctx context.Context) error {
	p.loading.Lock()
	defer p.loading.Unlock()
	return p.loadLocked(ctx)
}

func (p *Private) loadLocked(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	began := time.Now()

	known := map[string]bool{}
	if err := p.pairs(ctx, `SELECT id, '' FROM private_project`, func(id, _ string) { known[id] = true }); err != nil {
		return err
	}
	all, err := p.read(ctx, `SELECT id, pubkey, created_at, kind, tags FROM event WHERE kind = ANY($1)`,
		pq.Array([]int{KindGroupMetadata, KindGroupAdmins, KindGroupMembers}))
	if err != nil {
		return err
	}
	byID := map[string]records{}
	for id := range known {
		byID[id] = nil
	}
	for _, evt := range all {
		id := evt.Tags.GetD()
		byID[id] = append(byID[id], evt)
	}
	projects, keys := map[string]map[string]bool{}, map[string][]string{}
	for id, recs := range byID {
		private, members, err := whoMayRead(ctx, id, recs, known[id])
		if err != nil {
			return err
		}
		if !private {
			if known[id] {
				if _, err := p.db.ExecContext(ctx, `WITH gone AS (DELETE FROM private_event WHERE project = $1) DELETE FROM private_project WHERE id = $1`, id); err != nil {
					return err
				}
			}
			continue
		}
		projects[id] = members
		for _, evt := range recs {
			if !slices.Contains(keys[id], evt.PubKey) {
				keys[id] = append(keys[id], evt.PubKey)
			}
		}
		if _, err := p.db.ExecContext(ctx, `WITH named AS (INSERT INTO private_project VALUES ($1) ON CONFLICT DO NOTHING)
			INSERT INTO private_event SELECT id, $1 FROM event WHERE tagvalues && ARRAY['h:' || $1] OR (kind BETWEEN 39000 AND 39003 AND tagvalues && ARRAY['d:' || $1])
			ON CONFLICT DO NOTHING`, id); err != nil {
			return err
		}
	}
	events := map[string][]string{}
	if err := p.pairs(ctx, `SELECT id, project FROM private_event`, func(id, project string) { events[id] = append(events[id], project) }); err != nil {
		return err
	}

	p.mu.Lock()
	lost := false
	for id, before := range p.projects {
		for member := range before {
			if now, private := projects[id]; private && !now[member] {
				lost = true
			}
		}
	}
	for id := range projects {
		if _, before := p.projects[id]; !before {
			lost = true
		}
	}
	for id, at := range p.noted {
		if at.Before(began) {
			delete(p.noted, id)
		}
		for _, project := range p.events[id] { // stored while this was reading
			if _, private := projects[project]; private && !slices.Contains(events[id], project) {
				events[id] = append(events[id], project)
			}
		}
	}
	changed := !maps.EqualFunc(p.projects, projects, func(a, b map[string]bool) bool { return maps.Equal(a, b) })
	p.projects, p.keys, p.events = projects, keys, events
	p.mu.Unlock()
	if changed {
		log.Printf("private projects: %d, with %d events", len(projects), len(events))
	}
	if lost {
		p.onChange()
	}
	return nil
}

func (p *Private) pairs(ctx context.Context, query string, take func(a, b string)) error {
	rows, err := p.db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var a, b string
		if err := rows.Scan(&a, &b); err != nil {
			return err
		}
		take(a, b)
	}
	return rows.Err()
}

// marked says whether evt has the tag ["<mark>"]. Tags.Find passes over a tag
// without a value.
func marked(evt *nostr.Event, mark string) bool {
	return slices.ContainsFunc(evt.Tags, func(tag nostr.Tag) bool { return len(tag) > 0 && tag[0] == mark })
}

// whoMayRead decides about one project from its records. before says that it was
// private: then only "public" opens it, not a missing mark or missing details.
// Lists count from when today's owner got the project, or those of a former
// owner would come back.
func whoMayRead(ctx context.Context, id string, recs records, before bool) (private bool, members map[string]bool, err error) {
	owner, since, err := resolveOwnerSince(ctx, recs, id)
	if err != nil {
		return true, nil, err
	}
	details := latestEventFrom(recs.ofKind(KindGroupMetadata), owner, since)
	if details == nil { // nothing by the new owner yet: the hand-over speaks
		for _, evt := range recs.ofKind(KindGroupMetadata) {
			if details == nil || evt.CreatedAt > details.CreatedAt {
				details = evt
			}
		}
	}
	switch {
	case details != nil && marked(details, "private"):
	case details != nil && marked(details, "public"):
		return false, nil, nil
	case !before:
		return false, nil, nil
	}
	members = map[string]bool{}
	if !nostr.IsValidPublicKey(owner) {
		return true, members, nil
	}
	members[owner] = true
	add := func(list *nostr.Event) {
		if list == nil {
			return
		}
		for _, tag := range list.Tags {
			if len(tag) > 1 && tag[0] == "p" && tag[1] != "" {
				members[tag[1]] = true
			}
		}
	}
	add(latestEventFrom(recs.ofKind(KindGroupAdmins), owner, since))
	var counts []*nostr.Event
	for _, evt := range recs.ofKind(KindGroupMembers) {
		may, err := IsAuthorizedMetadataWriter(ctx, recs, id, KindGroupMembers, evt.PubKey)
		if err != nil {
			return true, nil, err
		}
		if may && evt.CreatedAt > since {
			counts = append(counts, evt)
		}
	}
	slices.SortFunc(counts, func(a, b *nostr.Event) int {
		if a.CreatedAt != b.CreatedAt {
			return int(b.CreatedAt - a.CreatedAt)
		}
		return strings.Compare(b.ID, a.ID)
	})
	if len(counts) > 0 {
		add(counts[0])
	}
	return true, members, nil
}
