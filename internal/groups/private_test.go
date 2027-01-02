package groups_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/eventstore/slicestore"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip77/negentropy"
	"github.com/nbd-wtf/go-nostr/nip77/negentropy/storage/vector"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/config"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/groups"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/relay"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

type privateTest struct {
	t       testing.TB
	db      *sql.DB
	private *groups.Private
	url     string
	at      nostr.Timestamp
}

func pub(key string) string { pk, _ := nostr.GetPublicKey(key); return pk }

func (p *privateTest) sign(key string, kind int, tags ...nostr.Tag) *nostr.Event {
	p.t.Helper()
	p.at++
	evt := &nostr.Event{Kind: kind, CreatedAt: p.at, Content: "x", Tags: tags}
	if err := evt.Sign(key); err != nil {
		p.t.Fatal(err)
	}
	return evt
}

func (p *privateTest) connect(key string) *nostr.Relay {
	p.t.Helper()
	conn, err := nostr.RelayConnect(context.Background(), p.url)
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = conn.Close() })
	if key != "" {
		// The relay sends its challenge beside the answer to a question about projects.
		p.ask(conn, nostr.Filter{Tags: nostr.TagMap{"h": {"none"}}})
		if err := conn.Auth(context.Background(), func(evt *nostr.Event) error { return evt.Sign(key) }); err != nil {
			p.t.Fatalf("sign in: %v", err)
		}
	}
	return conn
}

func (p *privateTest) ask(conn *nostr.Relay, filter nostr.Filter) (ids []string) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sub, err := conn.Subscribe(ctx, nostr.Filters{filter})
	if err != nil {
		p.t.Fatal(err)
	}
	defer sub.Unsub()
	for {
		select {
		case evt := <-sub.Events:
			ids = append(ids, evt.ID)
		case <-sub.EndOfStoredEvents:
			for len(sub.Events) > 0 {
				ids = append(ids, (<-sub.Events).ID)
			}
			return ids
		case reason := <-sub.ClosedReason:
			p.t.Fatalf("refused: %s", reason)
		case <-ctx.Done():
			p.t.Fatal("no answer")
		}
	}
}

func (p *privateTest) publish(conn *nostr.Relay, events ...*nostr.Event) {
	p.t.Helper()
	for _, evt := range events {
		if err := conn.Publish(context.Background(), *evt); err != nil {
			p.t.Fatalf("kind %d: %v", evt.Kind, err)
		}
	}
}

// until waits for what is done beside the answer.
func (p *privateTest) until(what string, done func() bool) {
	p.t.Helper()
	for began := time.Now(); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Since(began) > 15*time.Second {
			p.t.Fatalf("still not: %s", what)
		}
	}
}

type openedSync struct {
	t     testing.TB
	conn  *websocket.Conn
	first string
	ids   []string
}

func (s *openedSync) send(message ...any) []any {
	s.t.Helper()
	if err := s.conn.WriteJSON(message); err != nil {
		s.t.Fatal(err)
	}
	_ = s.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	for {
		var answer []any
		if err := s.conn.ReadJSON(&answer); err != nil {
			s.t.Fatal(err)
		}
		if strings.HasPrefix(answer[0].(string), "NEG-") {
			return answer
		}
	}
}

// openSync begins a sync as somebody who has no events and is not signed in.
func (p *privateTest) openSync(filter nostr.Filter) *openedSync {
	p.t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial(p.url, nil)
	if err != nil {
		p.t.Fatal(err)
	}
	_ = resp.Body.Close()
	p.t.Cleanup(func() { _ = conn.Close() })
	nothing := vector.New()
	nothing.Seal()
	neg := negentropy.New(nothing, 1<<20)
	s := &openedSync{t: p.t, conn: conn, first: neg.Start()}
	answer := s.send("NEG-OPEN", "s", filter, s.first)
	if answer[0] != "NEG-MSG" {
		p.t.Fatalf("no sync: %v", answer)
	}
	told := make(chan struct{})
	go func() {
		defer close(told)
		for id := range neg.HaveNots {
			s.ids = append(s.ids, id)
		}
	}()
	go func() { // nothing is missing at the relay; the library wants it read
		for range neg.Haves {
		}
	}()
	if _, err := neg.Reconcile(answer[2].(string)); err != nil {
		p.t.Fatal(err)
	}
	select {
	case <-told:
	case <-time.After(5 * time.Second):
		p.t.Fatal("the sync did not end")
	}
	return s
}

func startPrivate(t testing.TB) *privateTest {
	t.Helper()
	admin := testdb.Open(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable")
	name := fmt.Sprintf("private_%d", time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatal(err)
	}
	url := strings.Replace(testdb.URL(t, ""), "/nostr_test", "/"+name, 1)
	t.Cleanup(func() {
		drop, err := sql.Open("postgres", testdb.URL(t, ""))
		if err == nil {
			_, _ = drop.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`)
			_ = drop.Close()
		}
	})
	pool, err := sqlx.Open("postgres", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	store := &postgresql.PostgresBackend{DB: pool, QueryLimit: 1000, QueryIDsLimit: 500, QueryAuthorsLimit: 500, QueryKindsLimit: 50, QueryTagsLimit: 1000}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("postgres", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	if err := storage.EnsureTombstoneTable(raw); err != nil {
		t.Fatal(err)
	}
	if err := groups.EnsurePrivateTables(raw); err != nil {
		t.Fatal(err)
	}
	r := relay.NewRelayWithOptions(&config.Config{RelayName: "test", MaxMessageSize: 1 << 20}, store, nil, nil, nil)
	r.Negentropy = true
	storage.WireReplace(r, pool.DB)
	storage.WireDeletion(r, pool.DB)
	r.RejectEvent = append(r.RejectEvent, groups.RejectExternalMetadata("", store))
	private, err := groups.LoadPrivate(context.Background(), raw, r.EndSyncs)
	if err != nil {
		t.Fatal(err)
	}
	private.Register(r)
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go private.Run(ctx)
	server := httptest.NewServer(r)
	t.Cleanup(server.Close)
	r.ServiceURL = "ws" + strings.TrimPrefix(server.URL, "http")
	return &privateTest{t: t, db: raw, private: private, url: r.ServiceURL, at: nostr.Now() - 1000}
}

func TestPrivateProjectsAreForTheirMembers(t *testing.T) {
	p := startPrivate(t)
	owner, admin, member, other, stranger := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	id := "plans-" + pub(owner)[:16] + "-01234567"
	open := "open-" + pub(owner)[:16] + "-01234567"
	anyone := p.connect("")

	before := p.sign(member, 1)
	details := p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"name", "Plans"}, nostr.Tag{"private"}, nostr.Tag{"closed"})
	admins := p.sign(owner, 39001, nostr.Tag{"d", id}, nostr.Tag{"p", pub(admin), "add-user"})
	members := p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}, nostr.Tag{"p", pub(other)})
	message := p.sign(member, 9, nostr.Tag{"h", id})
	gone := p.sign(member, 9, nostr.Tag{"h", id})
	label := p.sign(member, 1985, nostr.Tag{"L", "status"}, nostr.Tag{"e", message.ID})
	comment := p.sign(member, 1111, nostr.Tag{"A", "39000:" + pub(owner) + ":" + id})
	deletion := p.sign(member, 5, nostr.Tag{"e", gone.ID})
	inside := []*nostr.Event{details, admins, members, message, label, comment, deletion}
	openDetails := p.sign(owner, 39000, nostr.Tag{"d", open}, nostr.Tag{"name", "Open"}, nostr.Tag{"public"})
	openMessage := p.sign(member, 9, nostr.Tag{"h", open})
	p.publish(anyone, before, details, admins, members, message, gone, label, comment, deletion, openDetails, openMessage)

	both := nostr.TagMap{"h": {id, open}}
	until := label.CreatedAt
	questions := map[string]nostr.Filter{
		"the project":  {Tags: nostr.TagMap{"h": {id}}},
		"two projects": {Tags: both},
		"its records":  {Kinds: []int{39000, 39001, 39002}, Tags: nostr.TagMap{"d": {id}}},
		"all projects": {Kinds: []int{39000}},
		"the member":   {Authors: []string{pub(member)}},
		"the named":    {Kinds: []int{39002}, Tags: nostr.TagMap{"p": {pub(member)}}},
		"everything":   {},
	}
	for _, evt := range inside {
		questions[fmt.Sprintf("id of kind %d", evt.Kind)] = nostr.Filter{IDs: []string{evt.ID}}
	}
	all := append([]*nostr.Event{before, openDetails, openMessage}, inside...)
	check := func(when string, readers map[string]string, seesInside bool) {
		t.Helper()
		for who, key := range readers {
			conn := p.connect(key)
			for what, filter := range questions {
				var want []string
				for _, evt := range all {
					if filter.Matches(evt) && (seesInside || !slices.Contains(inside, evt)) {
						want = append(want, evt.ID)
					}
				}
				got := p.ask(conn, filter)
				slices.Sort(got)
				slices.Sort(want)
				if !slices.Equal(got, want) {
					t.Errorf("%s, %s asks for %s: %d events, want %d", when, who, what, len(got), len(want))
				}
				if n, _, err := conn.Count(context.Background(), nostr.Filters{filter}); err != nil || int(n) != len(want) {
					t.Errorf("%s, %s counts %s: %d %v, want %d", when, who, what, n, err, len(want))
				}
			}
		}
	}
	outside := map[string]string{"nobody in particular": "", "a stranger": stranger}
	within := map[string]string{"the owner": owner, "an admin": admin, "a member": member}
	check("private", outside, false)
	check("private", within, true)
	if got := p.ask(anyone, nostr.Filter{Authors: []string{pub(member)}, Limit: 1, Until: &until}); len(got) != 1 || got[0] != before.ID {
		t.Errorf("one event before a hidden one: %d events, want the older post", len(got))
	}

	// A sync (NIP-77) names no id of theirs, and ends when a list changes.
	opened := p.openSync(nostr.Filter{Authors: []string{pub(member)}})
	slices.Sort(opened.ids)
	if want := []string{before.ID, openMessage.ID}; !slices.Contains(opened.ids, want[0]) || !slices.Contains(opened.ids, want[1]) || len(opened.ids) != 2 {
		t.Errorf("a sync tells %d ids, want 2", len(opened.ids))
	}
	p.publish(anyone, p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}))
	if answer := opened.send("NEG-MSG", "s", opened.first); answer[0] != "NEG-ERROR" || answer[2] != "CLOSED" {
		t.Errorf("an open sync goes on after a member was taken off: %v", answer[0])
	}
	p.publish(anyone, p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}, nostr.Tag{"p", pub(other)}))

	// What a stranger writes into it comes back to themselves, and to members.
	byStranger := p.sign(stranger, 9, nostr.Tag{"h", id})
	p.publish(anyone, byStranger)
	for key, want := range map[string]int{stranger: 1, member: 1, "": 0} {
		if got := p.ask(p.connect(key), nostr.Filter{IDs: []string{byStranger.ID}}); len(got) != want {
			t.Errorf("a stranger's own event: %d, want %d", len(got), want)
		}
	}

	// New events, and a member who is taken off the list while connected.
	live := func(key string) chan *nostr.Event {
		sub, err := p.connect(key).Subscribe(context.Background(), nostr.Filters{{Tags: nostr.TagMap{"h": {id}}, Kinds: []int{7}}})
		if err != nil {
			t.Fatal(err)
		}
		<-sub.EndOfStoredEvents
		return sub.Events
	}
	hears := func(events chan *nostr.Event) bool {
		select {
		case <-events:
			return true
		case <-time.After(700 * time.Millisecond):
			return false
		}
	}
	memberHears, otherHears, nobodyHears := live(member), live(other), live("")
	p.publish(anyone, p.sign(owner, 7, nostr.Tag{"h", id}))
	if !hears(memberHears) || !hears(otherHears) || hears(nobodyHears) {
		t.Error("a new event did not go to the members and nobody else")
	}
	shorter := p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)})
	p.publish(anyone, shorter, p.sign(owner, 7, nostr.Tag{"h", id}))
	if !hears(memberHears) || hears(otherHears) {
		t.Error("after a member was taken off the list: heard by the wrong ones")
	}
	if got := p.ask(p.connect(other), nostr.Filter{IDs: []string{message.ID}}); len(got) != 0 {
		t.Error("a former member reads")
	}

	// The same when a list is deleted, and not only some time later.
	p.publish(anyone, p.sign(admin, 5, nostr.Tag{"a", "39002:" + pub(admin) + ":" + id}), p.sign(owner, 7, nostr.Tag{"h", id}))
	if hears(memberHears) {
		t.Error("the list is deleted, and its member still hears")
	}

	// Neither a count nor the answer to a fleeting event tells what is there.
	if n, _, err := anyone.Count(context.Background(), nostr.Filters{{Kinds: []int{9}, Search: "x"}}); err == nil {
		t.Errorf("a search was counted: %d", n)
	}
	conn, resp, err := websocket.DefaultDialer.Dial(p.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	defer func() { _ = conn.Close() }()
	if err := conn.WriteJSON([]any{"EVENT", p.sign(stranger, 20_001, nostr.Tag{"h", id})}); err != nil {
		t.Fatal(err)
	}
	var answer []any
	if err := conn.ReadJSON(&answer); err != nil || strings.ContainsAny(fmt.Sprint(answer[3]), "0123456789") {
		t.Errorf("the answer to a fleeting event: %v %v", answer, err)
	}

	// Many lists at once wait for a few loads, not each for its own.
	var all30 sync.WaitGroup
	list := p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)})
	p.publish(anyone, list)
	for range 30 {
		all30.Add(1)
		go func() { defer all30.Done(); p.private.Note(list) }()
	}
	all30.Wait()
	if p.private.Hides(pub(member), byAnother(message)) || !p.private.Hides(pub(other), message) {
		t.Error("after many lists at once: open to the wrong ones")
	}

	// Neither details without a mark nor deleted details open it, also after a restart.
	still := func(when string) {
		t.Helper()
		again, err := groups.LoadPrivate(context.Background(), p.db, func() {})
		if err != nil {
			t.Fatal(err)
		}
		for name, now := range map[string]*groups.Private{"running": p.private, "restarted": again} {
			for _, evt := range []*nostr.Event{message, label, deletion} {
				if !now.Hides("", evt) || !now.Hides(pub(stranger), evt) {
					t.Errorf("%s, %s: kind %d is open", when, name, evt.Kind)
				}
			}
		}
	}
	p.publish(anyone, p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"name", "Plans"}))
	still("without a mark")
	p.publish(anyone, p.sign(owner, 5, nostr.Tag{"a", "39000:" + pub(owner) + ":" + id}))
	still("without details")

	// A hand-over does not open it. The lists stay as they stood then, until the new
	// owner signs one.
	p.publish(anyone, p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"}),
		p.sign(owner, 39001, nostr.Tag{"d", id}, nostr.Tag{"p", pub(admin), "add-user"}))
	adminsList := p.sign(admin, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}, nostr.Tag{"p", pub(other)})
	p.publish(anyone, adminsList)
	ownersList := p.sign(owner, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)})
	p.publish(anyone, ownersList)
	backdated := p.sign(owner, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other)})
	p.publish(anyone, p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"}, nostr.Tag{"transfer-to", pub(stranger)}))
	may := func(when string, want map[string]bool) {
		t.Helper()
		for reader, reads := range want {
			if p.private.Hides(reader, byAnother(message)) == reads {
				t.Errorf("%s: reads=%v, want %v", when, !reads, reads)
			}
		}
	}
	handedOver := map[string]bool{pub(stranger): true, pub(admin): true, pub(member): true, pub(other): false, "": false}
	may("after the hand-over", handedOver)
	for what, late := range map[string]*nostr.Event{"dated before the hand-over": backdated,
		"dated after it":            p.sign(owner, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other)}),
		"of admins, dated after it": p.sign(owner, 39001, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other), "add-user"})} {
		if err := anyone.Publish(context.Background(), *late); err == nil {
			t.Errorf("a list of the former owner was taken, %s", what)
		}
		may("after a list "+what, handedOver)
	}
	// Without the newest list the admin's older one would count, with one more in it.
	// The former owner is told so, and it is deleted once it does not count any more.
	stored := func(evt *nostr.Event) (n int) {
		if err := p.db.QueryRow(`SELECT count(*) FROM event WHERE id = $1`, evt.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, tag := range []nostr.Tag{{"a", "39002:" + pub(owner) + ":" + id}, {"e", ownersList.ID}} {
		if err := anyone.Publish(context.Background(), *p.sign(owner, 5, tag)); err == nil || !strings.Contains(err.Error(), "not deleted yet") {
			t.Errorf("a list that still counts, deleted by %s: %v", tag[0], err)
		}
	}
	if stored(ownersList) != 1 {
		t.Error("a list that still counts is gone")
	}
	may("after the former owner asked to delete their list", handedOver)
	first := p.sign(stranger, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other)})
	p.publish(anyone, first)
	theirs := map[string]bool{pub(stranger): true, pub(other): true, pub(admin): false, pub(member): false, pub(owner): false}
	may("after the new owner's first list", theirs)
	// They may delete it, and even so the lists from before never count again.
	p.publish(anyone, p.sign(stranger, 5, nostr.Tag{"e", first.ID}))
	onlyOwner := map[string]bool{pub(stranger): true, pub(other): false, pub(admin): false, pub(member): false, pub(owner): false}
	may("after the new owner deleted it again", onlyOwner)
	if again, err := groups.LoadPrivate(context.Background(), p.db, func() {}); err != nil {
		t.Fatal(err)
	} else if !again.Hides(pub(member), byAnother(message)) || again.Hides(pub(stranger), message) {
		t.Error("the same after a restart: open to the wrong ones")
	}
	p.publish(anyone, p.sign(stranger, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other)}))
	may("after the new owner signed anew", theirs)
	// The same with a list from before this was noted at all.
	if _, err := p.db.Exec(`DELETE FROM group_lists`); err != nil {
		t.Fatal(err)
	}
	p.publish(anyone, p.sign(stranger, 5, nostr.Tag{"a", "39002:" + pub(stranger) + ":" + id}))
	may("after the new owner deleted a list that was not noted", onlyOwner)
	p.publish(anyone, p.sign(stranger, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(other)}))
	may("after they signed once more", theirs)
	if stored(ownersList) != 0 {
		t.Error("the new owner has signed a list, and the former owner's is not deleted as asked")
	}
	if err := anyone.Publish(context.Background(), *ownersList); err == nil && stored(ownersList) != 0 {
		t.Error("the deleted list could be stored again")
	}
	p.publish(anyone, p.sign(admin, 5, nostr.Tag{"e", adminsList.ID})) // never asked before
	if stored(adminsList) != 0 {
		t.Error("a former admin cannot delete a list that counts for nothing")
	}
	// Only the word opens it.
	p.publish(anyone, p.sign(stranger, 39000, nostr.Tag{"d", id}, nostr.Tag{"public"}))
	if p.private.Hides("", message) || p.private.Hides("", label) {
		t.Error("public, and still hidden")
	}
	p.publish(anyone, p.sign(stranger, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"}), p.sign(stranger, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}))
	if !p.private.Hides("", message) || p.private.Hides(pub(member), message) {
		t.Error("private again: not for its members only")
	}

	// Marked private only now: also what points at its messages, and at that.
	late := "late-" + pub(owner)[:16] + "-01234567"
	lateMessage := p.sign(member, 9, nostr.Tag{"h", late})
	reaction := p.sign(member, 7, nostr.Tag{"e", lateMessage.ID})
	onReaction := p.sign(member, 1111, nostr.Tag{"E", reaction.ID})
	p.publish(anyone, lateMessage, reaction, onReaction, p.sign(owner, 39000, nostr.Tag{"d", late}, nostr.Tag{"private"}))
	p.until("what points at it is found", func() bool { return p.private.Hides("", onReaction) })
	p.until("and written down, for the counts", func() bool {
		var n int
		if err := p.db.QueryRow(`SELECT count(*) FROM private_event WHERE id = $1`, onReaction.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	})
	for _, evt := range []*nostr.Event{lateMessage, reaction, onReaction} {
		if got := p.ask(anyone, nostr.Filter{IDs: []string{evt.ID}}); len(got) != 0 {
			t.Errorf("made private later: kind %d is open", evt.Kind)
		}
		if n, _, err := anyone.Count(context.Background(), nostr.Filters{{IDs: []string{evt.ID}}}); n != 0 || err != nil {
			t.Errorf("made private later: kind %d is counted: %d %v", evt.Kind, n, err)
		}
	}

	// Lists that cannot be read after a change: for nobody, and no sync goes on.
	opened = p.openSync(nostr.Filter{Authors: []string{pub(member)}})
	_ = p.db.Close()
	p.private.Note(p.sign(stranger, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)}))
	if answer := opened.send("NEG-MSG", "s", opened.first); answer[0] != "NEG-ERROR" || answer[2] != "CLOSED" {
		t.Errorf("lists unreadable, and a sync goes on: %v", answer[0])
	}
	if !p.private.Hides(pub(member), byAnother(message)) {
		// A member's own message stays theirs, so ask for another's.
		t.Error("lists unreadable, and a member reads")
	}
	if p.private.Hides("", openMessage) {
		t.Error("lists of one project unreadable, and an open one is closed")
	}
}

// byAnother is evt as if somebody else had written it.
func byAnother(evt *nostr.Event) *nostr.Event {
	other := *evt
	other.PubKey = strings.Repeat("f", 64)
	return &other
}

// With a write-ahead log nothing replaces or deletes but khatru itself, and it
// leaves that to any hook it finds: a profile must still be saved.
func TestPrivateProjectsLeaveStoringAlone(t *testing.T) {
	p := startPrivate(t)
	store := &slicestore.SliceStore{}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	r := khatru.NewRelay()
	r.StoreEvent = append(r.StoreEvent, store.SaveEvent)
	r.QueryEvents = append(r.QueryEvents, store.QueryEvents)
	r.DeleteEvent = append(r.DeleteEvent, store.DeleteEvent)
	p.private.Register(r)
	if len(r.StoreEvent) != 1 || len(r.ReplaceEvent) != 0 || len(r.DeletionRequest) != 0 {
		t.Error("something was added to the hooks that store")
	}
	profile := p.sign(nostr.GeneratePrivateKey(), 0)
	if _, err := r.AddEvent(context.Background(), profile); err != nil {
		t.Fatal(err)
	}
	ch, err := store.QueryEvents(context.Background(), nostr.Filter{Kinds: []int{0}})
	if err != nil {
		t.Fatal(err)
	}
	saved := 0
	for range ch {
		saved++
	}
	if saved != 1 {
		t.Errorf("%d profiles saved, want 1", saved)
	}
}

// An event that only points at a private one stays hidden when writing that down
// fails, and when the relay stopped before it did.
func TestWhatWasNotWrittenDownStaysHidden(t *testing.T) {
	p := startPrivate(t)
	ctx := context.Background()
	owner := nostr.GeneratePrivateKey()
	id := "lost-" + pub(owner)[:16] + "-01234567"
	conn := p.connect("")
	message := p.sign(owner, 9, nostr.Tag{"h", id})
	p.publish(conn, p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"}), message)
	written := func(evt *nostr.Event) (n int) {
		if err := p.db.QueryRow(`SELECT count(*) FROM private_event WHERE id = $1`, evt.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	p.until("the message is written down", func() bool { return written(message) == 1 })
	p.private.Collect(ctx) // the message counts as followed now

	if _, err := p.db.Exec(`ALTER TABLE private_event RENAME TO private_event_away`); err != nil {
		t.Fatal(err)
	}
	reaction := p.sign(owner, 7, nostr.Tag{"e", message.ID})
	p.publish(conn, reaction)
	time.Sleep(500 * time.Millisecond) // for the insert to fail
	if _, err := p.db.Exec(`ALTER TABLE private_event_away RENAME TO private_event`); err != nil {
		t.Fatal(err)
	}
	if written(reaction) != 0 {
		t.Fatal("the insert did not fail, so this test shows nothing")
	}
	onReaction := &nostr.Event{Kind: 7, PubKey: "b", Tags: nostr.Tags{{"e", reaction.ID}}}
	if err := p.private.RefreshMuchLater(ctx); err != nil {
		t.Fatal(err)
	}
	if !p.private.Hides("", onReaction) {
		t.Error("the insert failed, and later what points at the reaction is open")
	}
	p.private.Collect(ctx)
	if written(reaction) != 1 {
		t.Error("the insert was not tried again")
	}

	if _, err := p.db.Exec(`DELETE FROM private_event WHERE id = $1`, reaction.ID); err != nil {
		t.Fatal(err)
	}
	// What it has to write at the start fails: it serves, and hides what it knew.
	if _, err := p.db.Exec(`CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'not now'; END $$;
		CREATE TRIGGER fail BEFORE INSERT OR UPDATE ON private_event FOR EACH STATEMENT EXECUTE FUNCTION fail()`); err != nil {
		t.Fatal(err)
	}
	again, err := groups.LoadPrivate(ctx, p.db, func() {})
	if err != nil {
		t.Fatalf("the relay does not start: %v", err)
	}
	if !again.Hides("", message) || !again.Hides("", reaction) {
		t.Error("what was hidden is open after a start that could not write")
	}
	if _, err := p.db.Exec(`ALTER TABLE private_event DISABLE TRIGGER fail`); err != nil {
		t.Fatal(err)
	}
	again.Collect(ctx)
	if !again.Hides("", onReaction) {
		t.Error("not written down before the relay stopped, and not found when it could write again")
	}
}

// Anybody can build a chain of events that each point at the one before. Following
// it must come to its end, and neither a list nor another project waits for that.
func TestALongChainHoldsNobodyUp(t *testing.T) {
	p := startPrivate(t)
	owner, member := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	const length = 600
	chained := func(n int) string { return fmt.Sprintf("%064x", n) }
	id := "chain-" + pub(owner)[:16] + "-01234567"
	if _, err := p.db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
		SELECT lpad(to_hex(n), 64, '0'), $1, 1600000000 + n, CASE WHEN n = 0 THEN 9 ELSE 7 END,
			jsonb_build_array(CASE WHEN n = 0 THEN jsonb_build_array('h', $2::text) ELSE jsonb_build_array('e', lpad(to_hex(n - 1), 64, '0')) END), '+', ''
		FROM generate_series(0, $3::int) n`, pub(nostr.GeneratePrivateKey()), id, length); err != nil {
		t.Fatal(err)
	}
	conn := p.connect("")
	quickly := func(what string, events ...*nostr.Event) {
		t.Helper()
		began := time.Now()
		p.publish(conn, events...)
		if took := time.Since(began); took > listsAreQuick {
			t.Errorf("%s took %v", what, took)
		}
	}
	// Production has two pods on one database.
	second, err := groups.LoadPrivate(context.Background(), p.db, func() {})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go second.Run(ctx)
	began := time.Now()
	details := p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"})
	quickly("marking it private", details)
	second.Note(details)
	other := "other-" + pub(owner)[:16] + "-01234567"
	message := p.sign(owner, 9, nostr.Tag{"h", other})
	quickly("another project", message, p.sign(owner, 39000, nostr.Tag{"d", other}, nostr.Tag{"private"}))
	quickly("its list", p.sign(owner, 39002, nostr.Tag{"d", other}, nostr.Tag{"p", pub(member)}))
	if !p.private.Hides("", message) || p.private.Hides(pub(member), message) {
		t.Error("the other project is not for its members")
	}
	last := &nostr.Event{Kind: 7, PubKey: "b", Tags: nostr.Tags{{"e", chained(length)}}}
	p.until("the end of the chain is hidden", func() bool { return p.private.Hides("", last) })
	t.Logf("a chain of %d was followed in %v", length, time.Since(began))
	p.until("the same on the second pod", func() bool { return second.Hides("", last) })
	for _, n := range []int{1, length / 3, length / 2, length - 1} {
		p.until(fmt.Sprintf("link %d hidden on the second pod", n), func() bool {
			return second.Hides("", &nostr.Event{Kind: 7, PubKey: "b", Tags: nostr.Tags{{"e", chained(n)}}})
		})
	}

	// The same when it was cut off halfway, and the relay started anew.
	if _, err := p.db.Exec(`DELETE FROM private_event WHERE project = $1 AND id > $2`, id, chained(length/2)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.db.Exec(`UPDATE private_event SET followed = false WHERE project = $1 AND id = $2`, id, chained(length/2)); err != nil {
		t.Fatal(err)
	}
	again, err := groups.LoadPrivate(context.Background(), p.db, func() {})
	if err != nil {
		t.Fatal(err)
	}
	go again.Run(ctx)
	p.until("the end of a chain that was cut off is hidden after a restart", func() bool { return again.Hides("", last) })
}

// listsAreQuick is generous, for a busy test machine.
const listsAreQuick = 2 * time.Second

// What counted for nothing under one owner does not count again under the next.
func TestHandedOnTwiceNobodyComesBack(t *testing.T) {
	for what, ownList := range map[string]bool{"the one between signs an admin list": true, "the one between signs nothing": false} {
		p := startPrivate(t)
		a, b, c, m, x := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
		id := "twice-" + pub(a)[:16] + "-01234567"
		d, private := nostr.Tag{"d", id}, nostr.Tag{"private"}
		person := func(key string) nostr.Tag { return nostr.Tag{"p", pub(key), "add-user"} }
		conn := p.connect("")
		message := p.sign(a, 9, nostr.Tag{"h", id})
		old := p.sign(a, 39002, d, person(m), person(x))
		reads := func(when string, want map[string]bool) {
			t.Helper()
			for key, may := range want {
				if p.private.Hides(pub(key), byAnother(message)) == may {
					t.Errorf("%s, %s: reads=%v, want %v", what, when, !may, may)
				}
			}
		}
		p.publish(conn, p.sign(a, 39000, d, private), old, message)
		p.publish(conn, p.sign(a, 39000, d, private, nostr.Tag{"transfer-to", pub(b)}))
		reads("handed over once", map[string]bool{a: false, b: true, m: true, x: true})
		if ownList {
			p.publish(conn, p.sign(b, 39001, d, person(a)))
			reads("signed", map[string]bool{a: true, b: true, m: false, x: false})
		} else if err := conn.Publish(context.Background(), *p.sign(a, 5, nostr.Tag{"e", old.ID})); err == nil {
			t.Errorf("%s: a list that counts was deleted", what)
		}
		p.publish(conn, p.sign(b, 39000, d, private, nostr.Tag{"transfer-to", pub(c)}))
		reads("handed on", map[string]bool{a: ownList, b: false, c: true, m: false, x: false})
		if !ownList { // asked before, and now it counts for nothing
			var n int
			if err := p.db.QueryRow(`SELECT count(*) FROM event WHERE id = $1`, old.ID).Scan(&n); err != nil || n != 0 {
				t.Errorf("%s: the list of the first owner is still there: %d %v", what, n, err)
			}
		}
		// Back to the one before, and on to the first: theirs from long ago stay out.
		p.publish(conn, p.sign(c, 39000, d, private, nostr.Tag{"transfer-to", pub(b)}))
		reads("handed back", map[string]bool{a: false, b: true, c: false, m: false, x: false})
		p.publish(conn, p.sign(b, 39000, d, private, nostr.Tag{"transfer-to", pub(a)}))
		reads("and to the first owner", map[string]bool{a: true, b: false, c: false, m: false, x: false})
	}
}

// People play with a private project in every order: lists, renames, hand-overs,
// deletions, and a pod of an older version that stores without writing down who is in.
// Whatever they do, nobody gets in but whom a list names that is signed in that step,
// and the new owner; a list of the owner's counts as it is; and a pod that starts
// anew sees the same.
func TestNobodyComesBackWhateverTheOrder(t *testing.T) {
	games := 15 // 120 take ten minutes
	if n, err := strconv.Atoi(os.Getenv("PRIVATE_GAMES")); err == nil {
		games = n
	}
	p := startPrivate(t)
	c := p.connect("")
	var keys []string
	for range 6 {
		keys = append(keys, nostr.GeneratePrivateKey())
	}
	who := func(key string) string { return strconv.Itoa(slices.Index(keys, key)) }
	happened := map[string]int{}
	for game := range games {
		r := rand.New(rand.NewPCG(uint64(game), 7))
		owner := keys[0]
		id := fmt.Sprintf("game-%s-%08x", pub(owner)[:16], game)
		d, private := nostr.Tag{"d", id}, nostr.Tag{"private"}
		message := p.sign(owner, 9, nostr.Tag{"h", id})
		p.publish(c, p.sign(owner, 39000, d, private), message)
		readers := func(now *groups.Private) (can string) {
			for _, key := range keys {
				if !now.Hides(pub(key), byAnother(message)) {
					can += who(key)
				}
			}
			return can
		}
		old := r.IntN(16) // the step in which an older pod stores
		admins, story := "", ""
		var signed []*nostr.Event
		for step := range 16 {
			before, may := readers(p.private), ""
			var written []byte
			if step == old {
				if err := p.db.QueryRow(`SELECT lists FROM group_lists WHERE id = $1`, id).Scan(&written); err != nil {
					t.Fatal(err)
				}
			}
			by, exact := owner, false
			if r.IntN(3) == 0 {
				by = keys[r.IntN(len(keys))]
			}
			did := ""
			try := func(evt *nostr.Event, name string) bool {
				err := c.Publish(context.Background(), *evt)
				did = who(by) + name
				if err != nil {
					did += " refused"
				}
				return err == nil
			}
			switch n := r.IntN(12); {
			case n < 5:
				kind, name := 39001, ":admins"
				if n < 3 {
					kind, name = 39002, ":members"
				}
				tags, named := nostr.Tags{d}, ""
				for _, key := range keys {
					if r.IntN(3) == 0 {
						tags = append(tags, nostr.Tag{"p", pub(key), "add-user"})
						named += who(key)
					}
				}
				evt := p.sign(by, kind, tags...)
				if try(evt, name+"["+named+"]") {
					signed, may = append(signed, evt), named
					if kind == 39001 {
						admins = named
					} else {
						exact = by == owner
					}
				}
			case n < 7:
				to := keys[r.IntN(len(keys))]
				if try(p.sign(by, 39000, d, private, nostr.Tag{"transfer-to", pub(to)}), "=>"+who(to)) && to != by {
					owner, may, admins = to, who(to), ""
				}
			case n < 9:
				mark := [][]string{{"private"}, {"name", "new"}}[r.IntN(2)]
				try(p.sign(by, 39000, d, mark), ":renames")
			case n < 10:
				try(p.sign(by, 5, nostr.Tag{"a", "39000:" + pub(by) + ":" + id}), ":deletes details")
			default:
				if len(signed) == 0 {
					continue
				}
				list := signed[r.IntN(len(signed))]
				by = keys[slices.IndexFunc(keys, func(key string) bool { return pub(key) == list.PubKey })]
				tag := nostr.Tag{"e", list.ID}
				if r.IntN(2) == 0 {
					tag = nostr.Tag{"a", fmt.Sprintf("%d:%s:%s", list.Kind, list.PubKey, id)}
				}
				try(p.sign(by, 5, tag), fmt.Sprintf(":deletes %d", list.Kind))
				if by == owner && list.Kind == 39001 {
					admins = ""
				}
			}
			if step == old {
				did += " (older pod)"
				if _, err := p.db.Exec(`UPDATE group_lists SET lists = $2 WHERE id = $1`, id, written); err != nil {
					t.Fatal(err)
				}
				if err := p.private.Load(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			story += ", " + did
			happened[regexp.MustCompile(`^\d(=>)?\d?|\[\d*\]`).ReplaceAllString(did, "$1")]++
			after := readers(p.private)
			for _, reader := range after {
				if !strings.ContainsRune(before+may, reader) {
					t.Errorf("game %d%s: %c reads who did not: %q, then %q", game, story, reader, before, after)
				}
			}
			for _, key := range keys {
				if want := key == owner || strings.Contains(may+admins, who(key)); exact && step != old && want != strings.Contains(after, who(key)) {
					t.Errorf("game %d%s: %q read, want the owner, %q and the admins %q", game, story, after, may, admins)
					break
				}
			}
			if !p.private.Hides("", message) {
				t.Errorf("game %d%s: open to all", game, story)
			}
			if step%4 != 3 {
				continue
			}
			again, err := groups.LoadPrivate(context.Background(), p.db, func() {})
			if err != nil {
				t.Fatal(err)
			}
			if anew := readers(again); anew != after {
				t.Errorf("game %d%s: %q read, after a restart %q", game, story, after, anew)
			}
		}
	}
	t.Logf("%d games: %v", games, happened)
}

// A list that took somebody out is gone, by any way there is: they stay out. And
// details that are deleted do not make an older word count again.
func TestWhoWasTakenOutStaysOut(t *testing.T) {
	owner, admin, m, x := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	person := func(key string) nostr.Tag { return nostr.Tag{"p", pub(key), "add-user"} }
	p := startPrivate(t)
	c := p.connect("")
	for n, what := range []string{"the admin deletes their list", "the admin may not write it any more", "nobody is an admin any more"} {
		id := fmt.Sprintf("out-%s-%08x", pub(owner)[:16], n)
		d := nostr.Tag{"d", id}
		message := p.sign(owner, 9, nostr.Tag{"h", id})
		admins := p.sign(owner, 39001, d, person(admin))
		p.publish(c, p.sign(owner, 39000, d, nostr.Tag{"private"}), message, admins, p.sign(owner, 39002, d, person(m), person(x)))
		list := p.sign(admin, 39002, d, person(m))
		p.publish(c, list)
		p.publish(c, []*nostr.Event{p.sign(admin, 5, nostr.Tag{"e", list.ID}), p.sign(owner, 39001, d), p.sign(owner, 5, nostr.Tag{"e", admins.ID})}[n])
		if !p.private.Hides(pub(x), message) || p.private.Hides(pub(m), message) {
			t.Errorf("%s: who was taken out reads=%v, the other member reads=%v", what, !p.private.Hides(pub(x), message), !p.private.Hides(pub(m), message))
		}
		if err := c.Publish(context.Background(), *p.sign(owner, 39002, d, nostr.Tag{"expiration", fmt.Sprint(nostr.Now() + 9999)})); err == nil {
			t.Error("a list that expires was taken")
		}
	}
	gone := "gone-" + pub(owner)[:16] + "-01234567"
	inGone := p.sign(owner, 9, nostr.Tag{"h", gone})
	handOver := p.sign(owner, 39000, nostr.Tag{"d", gone}, nostr.Tag{"private"}, nostr.Tag{"transfer-to", pub(admin)})
	p.publish(c, inGone, p.sign(owner, 39002, nostr.Tag{"d", gone}, person(m)), handOver, p.sign(admin, 39002, nostr.Tag{"d", gone}, person(x)))
	if _, err := p.db.Exec(`DELETE FROM event WHERE id = $1`, handOver.ID); err != nil {
		t.Fatal(err)
	}
	if err := p.private.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{m, x, admin} {
		if !p.private.Hides(pub(key), byAnother(inGone)) {
			t.Error("a hand-over is gone from the database, and somebody but the owner reads")
		}
	}
	id := "word-" + pub(owner)[:16] + "-01234567"
	d := nostr.Tag{"d", id}
	message := p.sign(owner, 9, nostr.Tag{"h", id})
	p.publish(c, message, p.sign(owner, 39000, d, nostr.Tag{"public"}, nostr.Tag{"transfer-to", pub(m)}), p.sign(m, 39000, d, nostr.Tag{"private"}))
	p.publish(c, p.sign(m, 5, nostr.Tag{"a", "39000:" + pub(m) + ":" + id}))
	if !p.private.Hides("", message) {
		t.Error("the former owner's word opens what the new one made private")
	}
}

// What private events cost: go test -run xxx -bench Private ./internal/groups
func BenchmarkPrivate(b *testing.B) {
	p := startPrivate(b)
	owner := nostr.GeneratePrivateKey()
	id := "many-" + pub(owner)[:16] + "-01234567"
	if _, err := p.db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig)
		SELECT encode(sha256(n::text::bytea), 'hex'), $1, 1700000000 + n, 9, jsonb_build_array(jsonb_build_array('h', CASE WHEN n % 4 = 0 THEN 'open' ELSE $2 END)), 'x', ''
		FROM generate_series(1, 200000) n`, pub(owner), id); err != nil {
		b.Fatal(err)
	}
	if _, err := p.db.Exec(`ANALYZE event`); err != nil {
		b.Fatal(err)
	}
	conn := p.connect("")
	began := time.Now()
	p.publish(conn, p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{"private"}))
	marked := time.Since(began)
	for n := 0; n < 150_000; time.Sleep(50 * time.Millisecond) {
		if err := p.db.QueryRow(`SELECT count(*) FROM private_event WHERE followed`).Scan(&n); err != nil {
			b.Fatal(err)
		}
	}
	fmt.Printf("200,000 events, 150,000 of them private: marked in %v, all collected after %v\n", marked, time.Since(began))
	timed := func(what string, do func()) {
		b.Run(what, func(b *testing.B) {
			for b.Loop() {
				do()
			}
		})
	}
	for what, filter := range map[string]nostr.Filter{
		"count/author":  {Authors: []string{pub(owner)}},
		"count/project": {Tags: nostr.TagMap{"h": {id}}},
		"count/other":   {Kinds: []int{1}},
	} {
		timed(what, func() {
			if _, _, err := conn.Count(context.Background(), nostr.Filters{filter}); err != nil {
				b.Fatal(err)
			}
		})
	}
	list := p.sign(owner, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(owner)})
	p.publish(conn, list)
	timed("one list", func() { p.private.Note(list) })
	timed("a start, with everything known", func() {
		if _, err := groups.LoadPrivate(context.Background(), p.db, func() {}); err != nil {
			b.Fatal(err)
		}
	})
}
