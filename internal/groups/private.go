package groups

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strconv"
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

	loading sync.Mutex // one load of the lists at a time
	asking  sync.Mutex
	next    *loadRun // the one that has not begun yet

	mu       sync.RWMutex
	projects map[string]map[string]bool // of each private project, who may read; nil: nobody
	events   map[string][]string        // of each event in one, the projects, also once deleted
	noted    map[string]time.Time       // when an event was added that a running refresh may miss
	opened   []string                   // projects made public, whose events are still written down
	unsaved  map[belonging]bool         // noted, but not written down yet

	wake chan struct{} // for Run: there is something to collect

	collecting sync.Mutex // one collect at a time
	looked     belonging  // how far lookAgain has come, in the table's order
	lookedAll  bool
}

// belonging says that an event belongs to a project.
type belonging struct{ event, project string }

const (
	privateRefresh = time.Minute
	privateRetry   = 5 * time.Second
	privateTimeout = 20 * time.Second
	// refreshTime is for reading all that belongs to private projects. Without it
	// the relay does not start.
	refreshTime = 2 * time.Minute

	// listWait is how long an event waits for the lists it changes. After that the
	// project is shut until they are read, and what comes after is not held up.
	listWait = time.Second

	// followAtOnce is from how many events one step of collecting begins.
	followAtOnce = 1000
	// collectFor is after how long collecting looks whether other projects have
	// become private meanwhile.
	collectFor = 5 * time.Second
)

// EnsurePrivateTables creates what Private remembers: which projects were
// marked private, since only the word "public" opens one again, and which events
// belong to them, since a deletion still names its event when that is gone.
func EnsurePrivateTables(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS private_project (id text PRIMARY KEY);
		CREATE TABLE IF NOT EXISTS private_event (id text NOT NULL, project text NOT NULL, followed boolean NOT NULL DEFAULT false, PRIMARY KEY (id, project));
		CREATE INDEX IF NOT EXISTS private_event_project ON private_event (project);
		CREATE INDEX IF NOT EXISTS private_event_open ON private_event (project) WHERE NOT followed`)
	if err != nil {
		return fmt.Errorf("create private project tables: %w", err)
	}
	return nil
}

// LoadPrivate reads which projects are private, for whom, and which events are
// known to belong to them. The relay must not serve without it. onChange is called
// when somebody may have lost access. Run has to run while the relay serves.
func LoadPrivate(ctx context.Context, db *sql.DB, onChange func()) (*Private, error) {
	p := &Private{db: db, onChange: onChange, noted: map[string]time.Time{}, unsaved: map[belonging]bool{}, wake: make(chan struct{}, 1)}
	if err := p.load(ctx); err != nil {
		return nil, err
	}
	if err := p.refresh(ctx); err != nil {
		return nil, err
	}
	// Most often this finds nothing new and is through at once. If it is much, or
	// fails, Run goes on with it: what is known is hidden already.
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	if p.collect(ctx) {
		p.wakeRun()
	}
	return p, nil
}

// loadRun is a load of some projects that several callers wait for.
type loadRun struct {
	ids  []string
	done chan struct{}
	err  error
}

// reload is a load of the projects ids that begins after the call. Calls that come
// while another load runs share the next one, or many lists at once would each
// wait for their own.
func (p *Private) reload(ids []string) *loadRun {
	p.asking.Lock()
	defer p.asking.Unlock()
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
			run.err = p.loadLocked(context.Background(), run.ids)
		}()
	}
	run.ids = append(run.ids, ids...)
	return run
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
// its message got lost. It also collects the events of projects made private.
func (p *Private) Run(ctx context.Context) {
	every := time.NewTicker(privateRefresh)
	defer every.Stop()
	retry := make(<-chan time.Time)
	for {
		all := true
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		case <-retry:
		case <-p.wake:
			all = false
		}
		if all {
			if err := p.load(ctx); err != nil {
				log.Printf("private projects: lists not read, the last known ones stay: %v", err)
				retry = time.After(privateRetry)
				continue
			}
		}
		if p.collect(ctx) {
			p.wakeRun()
		}
	}
}

func (p *Private) wakeRun() {
	select {
	case p.wake <- struct{}{}:
	default: // it will look anyway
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
		run := p.reload(ids)
		select {
		case <-run.done:
			if run.err != nil {
				log.Printf("private projects: lists not read after a change: %v", run.err)
				p.closeUnread(ids)
			}
		case <-time.After(listWait):
			log.Printf("private projects: lists not read in time after a change")
			p.closeUnread(ids)
			p.reload(ids) // begins after closing, so it opens them again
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
		one := belonging{evt.ID, id}
		p.unsaved[one] = true
		go func() {
			if err := p.save(context.Background(), one); err != nil {
				log.Printf("private projects: an event was not noted, tried again within a minute: %v", err)
			}
		}()
	}
}

func (p *Private) save(ctx context.Context, one belonging) error {
	if err := p.exec(ctx, `INSERT INTO private_event VALUES ($1, $2) ON CONFLICT DO NOTHING`, one.event, one.project); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.unsaved, one)
	return nil
}

// closeUnread shuts projects that are or become private: who may read them now is
// not known.
func (p *Private) closeUnread(ids []string) {
	p.mu.Lock()
	for _, id := range ids {
		p.projects[id] = nil
	}
	p.mu.Unlock()
	p.onChange()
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
func (p *Private) countHidden(ctx context.Context, reader string, filter nostr.Filter) (n int64, err error) {
	var ids []string
	p.mu.RLock()
	for id, members := range p.projects {
		if !members[reader] {
			ids = append(ids, id)
		}
	}
	p.mu.RUnlock()
	if len(ids) == 0 {
		return 0, nil
	}
	query := `SELECT count(*) FROM event WHERE id IN (SELECT id FROM private_event WHERE project = ANY($1)) AND pubkey <> $2`
	args := []any{pq.Array(ids), reader}
	and := func(condition string, arg any) {
		args = append(args, arg)
		query += fmt.Sprintf(" AND "+condition, len(args))
	}
	if filter.IDs != nil {
		and("id = ANY($%d)", pq.Array(filter.IDs))
	}
	if filter.Kinds != nil {
		and("kind = ANY($%d)", pq.Array(filter.Kinds))
	}
	if filter.Authors != nil {
		and("pubkey = ANY($%d)", pq.Array(filter.Authors))
	}
	for name, values := range filter.Tags {
		tags := make([]string, len(values))
		for i, value := range values {
			tags[i] = name + ":" + value
		}
		and("tagvalues && $%d", pq.Array(tags))
	}
	if filter.Since != nil {
		and("created_at >= $%d", int64(*filter.Since))
	}
	if filter.Until != nil {
		and("created_at <= $%d", int64(*filter.Until))
	}
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	err = p.db.QueryRowContext(ctx, query, args...).Scan(&n)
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

// load reads the lists of all projects anew and takes them over whole, or not at
// all.
func (p *Private) load(ctx context.Context) error {
	p.loading.Lock()
	defer p.loading.Unlock()
	return p.loadLocked(ctx, nil)
}

// loadLocked is load, of the projects only or of all if that is nil. It does not
// touch their events, which may be many: changes wait for it.
func (p *Private) loadLocked(ctx context.Context, only []string) error {
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()

	known := map[string]bool{}
	which, tags := ``, []string(nil)
	args := []any{pq.Array([]int{KindGroupMetadata, KindGroupAdmins, KindGroupMembers})}
	if only != nil {
		for _, id := range only {
			tags = append(tags, "d:"+id)
		}
		which, args = ` AND tagvalues && $2`, append(args, pq.Array(tags))
	}
	if err := p.pairs(ctx, `SELECT id, '' FROM private_project WHERE $1::text[] IS NULL OR id = ANY($1)`, func(id, _ string) { known[id] = true }, pq.Array(only)); err != nil {
		return err
	}
	all, err := p.read(ctx, `SELECT id, pubkey, created_at, kind, tags FROM event WHERE kind = ANY($1)`+which, args...)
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
	signed := map[string]nostr.Timestamp{}
	var broken error
	if err := p.pairs(ctx, `SELECT id, since::text FROM group_lists_signed WHERE $1::text[] IS NULL OR id = ANY($1)`, func(id, since string) {
		at, err := strconv.ParseInt(since, 10, 64)
		broken = errors.Join(broken, err)
		signed[id] = nostr.Timestamp(at)
	}, pq.Array(only)); err != nil || broken != nil {
		return errors.Join(err, broken)
	}
	projects := map[string]map[string]bool{}
	var opened []string
	for id, recs := range byID {
		lastSigned, noted := signed[id]
		if !noted {
			lastSigned = NotSigned
		}
		private, members, err := whoMayRead(ctx, id, recs, known[id], lastSigned)
		if err != nil {
			return err
		}
		change := ``
		switch {
		case private && !known[id]:
			change = `INSERT INTO private_project VALUES ($1) ON CONFLICT DO NOTHING`
		case !private && known[id]:
			change = `DELETE FROM private_project WHERE id = $1`
			opened = append(opened, id)
		}
		if change != "" {
			if _, err := p.db.ExecContext(ctx, change, id); err != nil {
				return err
			}
		}
		if private {
			projects[id] = members
		}
	}

	p.mu.Lock()
	if only != nil { // the others stay as they are
		for id, members := range p.projects {
			if !slices.Contains(only, id) {
				projects[id] = members
			}
		}
	}
	lost, added := false, false
	for id, members := range projects {
		before, was := p.projects[id]
		if !was {
			lost, added = true, true
		}
		for member := range before {
			lost = lost || !members[member]
		}
	}
	changed := !maps.EqualFunc(p.projects, projects, func(a, b map[string]bool) bool { return maps.Equal(a, b) })
	p.projects = projects
	p.opened = append(p.opened, opened...)
	p.mu.Unlock()
	if changed {
		log.Printf("private projects: %d", len(projects))
	}
	if added || len(opened) > 0 {
		p.wakeRun()
	}
	if lost {
		p.onChange()
	}
	return nil
}

// refresh reads which events are known to belong to private projects.
func (p *Private) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, refreshTime)
	defer cancel()
	began := time.Now()
	events := map[string][]string{}
	if err := p.pairs(ctx, `SELECT id, project FROM private_event`, func(id, project string) { events[id] = append(events[id], project) }); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	waiting := map[string]bool{}
	for one := range p.unsaved {
		waiting[one.event] = true
	}
	for id, at := range p.noted {
		if at.Before(began.Add(-privateTimeout)) && !waiting[id] { // written down long since
			delete(p.noted, id)
			continue
		}
		for _, project := range p.events[id] {
			if !slices.Contains(events[id], project) {
				events[id] = append(events[id], project)
			}
		}
	}
	p.events = events
	return nil
}

// collect writes down which events belong to private projects, and forgets those
// of projects made public. An event that names its project is hidden without it;
// it is for what only points at one, and for counting. It may take long and nobody
// waits for it. more says that it has not finished; where to go on is in the table.
//
// Every pod does it, and they share the table: what another has found first is
// taken over from there at the end, which comes after collectFor at the latest.
func (p *Private) collect(ctx context.Context) (more bool) {
	p.collecting.Lock()
	defer p.collecting.Unlock()
	began := time.Now()
	p.mu.Lock()
	opened := p.opened
	p.opened = nil
	ids := slices.Collect(maps.Keys(p.projects))
	all := slices.Clone(ids)
	unsaved := slices.Collect(maps.Keys(p.unsaved))
	p.mu.Unlock()
	failed := func(err error) {
		if ctx.Err() == nil {
			log.Printf("private projects: events not collected, tried again within a minute: %v", err)
		}
	}
	for _, one := range unsaved {
		if err := p.save(ctx, one); err != nil {
			failed(err)
			break // the others would fare no better
		}
	}
	for _, id := range opened {
		if err := p.exec(ctx, `DELETE FROM private_event WHERE project = $1 AND NOT EXISTS (SELECT 1 FROM private_project WHERE id = $1)`, id); err != nil {
			failed(err)
		}
	}
	for _, id := range ids {
		if err := p.collectNamed(ctx, id); err != nil {
			failed(err)
		}
	}
	// One step for each in turn: a project with very much must not hold up others.
	again := !p.lookedAll
	for (len(ids) > 0 || again) && ctx.Err() == nil && time.Since(began) < collectFor {
		ids = slices.DeleteFunc(ids, func(id string) bool {
			more, err := p.follow(ctx, id)
			if err != nil {
				failed(err)
			}
			return err != nil || !more
		})
		if again {
			if err := p.lookAgain(ctx); err != nil {
				failed(err)
				again = false // for now; where it was is kept
			} else if p.lookedAll {
				again = false
				ids = all // it may have found something to follow
			}
		}
	}
	if err := p.refresh(ctx); err != nil {
		failed(err)
	}
	return len(ids) > 0 || again
}

// lookAgain finds once after every start what points at known events and was not
// written down, because the relay stopped just after storing it. It does one
// portion, from where the last one ended.
func (p *Private) lookAgain(ctx context.Context) error {
	tags := map[string][]string{}
	n, last := 0, p.looked
	if err := p.pairs(ctx, `SELECT id, project FROM private_event WHERE (id, project) > ($1, $2) ORDER BY id, project LIMIT $3`, func(evt, project string) {
		n, last = n+1, belonging{evt, project}
		tags[project] = append(tags[project], "e:"+evt, "E:"+evt)
	}, p.looked.event, p.looked.project, followAtOnce); err != nil {
		return err
	}
	for project, pointers := range tags {
		if err := p.learnPointing(ctx, project, pointers); err != nil {
			return err
		}
	}
	p.looked, p.lookedAll = last, n < followAtOnce
	return nil
}

// learnPointing keeps the events that have one of tags as belonging to the project
// id, and still to be followed.
func (p *Private) learnPointing(ctx context.Context, id string, tags []string) error {
	return p.learn(ctx, id, `tagvalues && $2 AND kind = ANY($3)`, pq.Array(tags), pq.Array(pointing))
}

// collectNamed writes down the events that name the project id themselves.
func (p *Private) collectNamed(ctx context.Context, id string) error {
	tags := []string{"h:" + id}
	err := p.pairs(ctx, `SELECT DISTINCT pubkey, '' FROM event WHERE kind BETWEEN 39000 AND 39003 AND tagvalues && ARRAY['d:' || $1]`, func(key, _ string) {
		for _, kind := range metadataKindNames {
			address := kind + ":" + key + ":" + id
			tags = append(tags, "a:"+address, "A:"+address)
		}
	}, id)
	if err != nil {
		return err
	}
	return p.learn(ctx, id, `tagvalues && $2 OR (kind BETWEEN 39000 AND 39003 AND tagvalues && ARRAY['d:' || $1])`, pq.Array(tags))
}

// learn writes down the events that meet condition as belonging to the project id
// ($1), and keeps them, also those that another pod has written down already.
func (p *Private) learn(ctx context.Context, id, condition string, args ...any) error {
	query := `WITH found AS MATERIALIZED (SELECT id FROM event WHERE ` + condition + `),
		added AS (INSERT INTO private_event SELECT id, $1 FROM found ON CONFLICT DO NOTHING)
		SELECT id, '' FROM found`
	args = append([]any{id}, args...)
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	var found []string
	if err := p.pairs(ctx, query, func(evt, _ string) { found = append(found, evt) }, args...); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, evt := range found {
		if !slices.Contains(p.events[evt], id) {
			p.events[evt] = append(p.events[evt], id)
			p.noted[evt] = time.Now()
		}
	}
	return nil
}

// follow finds what points at events of the project id that were not followed yet,
// one step further. What it finds is to be followed in turn; more says that there
// is such. Each step is written down by itself: a chain of events that each point
// at the one before needs as many lookups as it has links, whoever does them, and
// one query for all of it would run into its time limit and begin anew for ever.
func (p *Private) follow(ctx context.Context, id string) (more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	var from, tags []string
	if err := p.pairs(ctx, `SELECT id, '' FROM private_event WHERE project = $1 AND NOT followed LIMIT $2`, func(evt, _ string) {
		from = append(from, evt)
		tags = append(tags, "e:"+evt, "E:"+evt)
	}, id, followAtOnce); err != nil || len(from) == 0 {
		return false, err
	}
	if err := p.learnPointing(ctx, id, tags); err != nil {
		return false, err
	}
	return true, p.exec(ctx, `UPDATE private_event SET followed = true WHERE project = $1 AND id = ANY($2)`, id, pq.Array(from))
}

func (p *Private) exec(ctx context.Context, query string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, privateTimeout)
	defer cancel()
	_, err := p.db.ExecContext(ctx, query, args...)
	return err
}

func (p *Private) pairs(ctx context.Context, query string, take func(a, b string), args ...any) error {
	rows, err := p.db.QueryContext(ctx, query, args...)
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
// Lists count from when today's owner got the project; until they have signed one,
// see listsHandedOver.
func whoMayRead(ctx context.Context, id string, recs records, before bool, signed nostr.Timestamp) (private bool, members map[string]bool, err error) {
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
	admins := latestEventFrom(recs.ofKind(KindGroupAdmins), owner, since)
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
	list := newestOf(counts)
	if admins == nil && list == nil && signed != since {
		admins, list = listsHandedOver(recs, owner, since)
	}
	add(admins)
	add(list)
	return true, members, nil
}

// listsHandedOver returns the lists as they stood when owner got the project at
// since. They count until owner has signed either list. What the former owner
// signs later does not: it is dated later, or refused (RejectExternalMetadata),
// whatever its date. Nor does what was signed before the former owner had the
// project: under them it may have counted for nothing any more, and with it
// somebody who was taken out would be back.
func listsHandedOver(recs records, owner string, since nostr.Timestamp) (admins, members *nostr.Event) {
	former, from, ok := formerOwner(recs, owner, since)
	if !ok {
		return nil, nil
	}
	admins = newestOf(between(recs.ofKind(KindGroupAdmins), from, since))
	if admins != nil && admins.PubKey != former {
		return nil, nil
	}
	members = newestOf(between(recs.ofKind(KindGroupMembers), from, since))
	if members != nil && members.PubKey != former && !mayWriteMembers(admins, members.PubKey) {
		members = nil
	}
	return admins, members
}

// formerOwner returns who handed the project to owner at since, and when they had
// got it themselves: notTransferred if they created it. Not ok: that cannot be
// told, and nothing from before may count.
func formerOwner(recs records, owner string, since nostr.Timestamp) (former string, from nostr.Timestamp, ok bool) {
	details := recs.ofKind(KindGroupMetadata)
	for _, evt := range details {
		if evt.CreatedAt == since && evt.PubKey != owner && getTagValue(evt, "transfer-to") == owner {
			former = evt.PubKey
		}
	}
	if former == "" {
		return "", 0, false
	}
	from = notTransferred
	for _, evt := range details {
		if evt.PubKey != former && evt.CreatedAt < since && evt.CreatedAt > from && getTagValue(evt, "transfer-to") == former {
			from = evt.CreatedAt
		}
	}
	if from != notTransferred {
		return former, from, true
	}
	if match := ownerPattern.FindStringSubmatch(details[0].Tags.GetD()); match != nil {
		return former, from, strings.HasPrefix(former, match[1])
	}
	return former, from, earliestEvent(details).PubKey == former
}

// between returns the events dated after from and no later than until.
func between(events []*nostr.Event, from, until nostr.Timestamp) (some []*nostr.Event) {
	for _, evt := range events {
		if evt.CreatedAt > from && evt.CreatedAt <= until {
			some = append(some, evt)
		}
	}
	return some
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
