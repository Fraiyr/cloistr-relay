package groups_test

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/groups"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/storage"
)

// put stores events past the relay's checks, as an older version has.
func (p *privateTest) put(events ...*nostr.Event) {
	p.t.Helper()
	for _, evt := range events {
		tags, _ := json.Marshal(evt.Tags)
		if _, err := p.db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			evt.ID, evt.PubKey, evt.CreatedAt, evt.Kind, tags, evt.Content, evt.Sig); err != nil {
			p.t.Fatal(err)
		}
	}
}

// Anybody can make a group. One that cannot be written down must neither keep the
// relay from starting, nor be open, nor change anything for the others.
func TestAGroupThatCannotBeWrittenDown(t *testing.T) {
	p := startPrivate(t)
	ctx := context.Background()
	owner, member, stranger := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	named := func(slug string) string { return slug + "-" + pub(owner)[:16] + "-01234567" }
	// As long as the index on tags takes it, and nothing that could be compressed.
	random := make([]byte, 2696-len(named("")))
	for i := range random {
		random[i] = "abcdefghijklmnopqrstuvwxyz0123456789"[rand.IntN(36)]
	}
	long, stuck, unmarked, good, open := named(string(random)), named("stuck"), named("unmarked"), named("good"), named("open")
	if _, err := p.db.Exec(`INSERT INTO group_lists VALUES ($1, '{}')`, long); err == nil {
		t.Fatal("the long id can be a key, so this test shows nothing")
	}
	if _, err := p.db.Exec(`CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'not this one'; END $$;
		CREATE TRIGGER fail BEFORE INSERT OR UPDATE ON group_lists FOR EACH ROW WHEN (NEW.id LIKE 'stuck-%') EXECUTE FUNCTION fail();
		CREATE TRIGGER fail BEFORE INSERT ON private_project FOR EACH ROW WHEN (NEW.id LIKE 'unmarked-%') EXECUTE FUNCTION fail()`); err != nil {
		t.Fatal(err)
	}
	message := map[string]*nostr.Event{}
	var ofLong []*nostr.Event
	for _, id := range []string{long, stuck, unmarked, good, open} {
		mark := "private"
		if id == stuck || id == open {
			mark = "public"
		}
		message[id] = p.sign(member, 9, nostr.Tag{"h", id})
		details, list := p.sign(owner, 39000, nostr.Tag{"d", id}, nostr.Tag{mark}), p.sign(owner, 39002, nostr.Tag{"d", id}, nostr.Tag{"p", pub(member)})
		p.put(details, list, message[id])
		if id == long {
			ofLong = []*nostr.Event{details, list}
		}
	}

	// The start of a relay, as in cmd/relay.
	if err := storage.EnsureTombstoneTable(p.db); err != nil {
		t.Fatalf("the relay does not start: %v", err)
	}
	if err := groups.EnsurePrivateTables(p.db); err != nil {
		t.Fatalf("the relay does not start: %v", err)
	}
	private, err := groups.LoadPrivate(ctx, p.db, func() {})
	if err != nil {
		t.Fatalf("the relay does not start: %v", err)
	}
	// Signed by somebody else, since everybody gets their own.
	in := func(id string) *nostr.Event { return p.sign(stranger, 9, nostr.Tag{"h", id}) }
	reads := func(private *groups.Private, id, key string, want bool) {
		t.Helper()
		reader := ""
		if key != "" {
			reader = pub(key)
		}
		if private.Hides(reader, in(id)) == want {
			t.Errorf("%.8s: read is %v, want %v", id, !want, want)
		}
	}
	for _, id := range []string{long, stuck, unmarked} {
		reads(private, id, owner, true)
		reads(private, id, member, false)
		reads(private, id, "", false)
	}
	reads(private, good, member, true)
	reads(private, good, "", false)
	reads(private, open, "", true)

	// What cannot be written down of one does not hold up the others.
	later := map[string]*nostr.Event{}
	for _, id := range []string{long, good} {
		later[id] = p.sign(member, 7, nostr.Tag{"e", message[id].ID}, nostr.Tag{"h", id})
		private.Note(later[id])
	}
	private.Collect(ctx)
	p.until("the reaction in the other project is written down", func() bool {
		var n int
		_ = p.db.QueryRow(`SELECT count(*) FROM private_event WHERE id = $1`, later[good].ID).Scan(&n)
		return n == 1
	})
	if err := private.RefreshMuchLater(ctx); err != nil {
		t.Fatal(err)
	}
	if !private.Hides("", p.sign(stranger, 7, nostr.Tag{"e", later[long].ID})) {
		t.Error("a reaction in the long one is forgotten")
	}

	// Once it can be written down, it is as its owner says.
	if _, err := p.db.Exec(`ALTER TABLE group_lists DISABLE TRIGGER fail; ALTER TABLE private_project DISABLE TRIGGER fail`); err != nil {
		t.Fatal(err)
	}
	if err := private.Load(ctx); err != nil {
		t.Fatal(err)
	}
	reads(private, stuck, "", true)
	reads(private, unmarked, member, true)
	reads(private, unmarked, "", false)
	reads(private, long, "", false)

	// Who made the long one can still delete it, by the ids of its events.
	conn := p.connect(owner)
	p.publish(conn, p.sign(owner, 5, nostr.Tag{"e", ofLong[0].ID}, nostr.Tag{"e", ofLong[1].ID}))
	var left int
	if err := p.db.QueryRow(`SELECT count(*) FROM event WHERE kind IN (39000, 39002) AND tagvalues && ARRAY['d:' || $1]`, long).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d events of it are left: %v", left, err)
	}
}

// An event without any tags, and tags that are null, which a client can send too.
func TestTagsThatAreNull(t *testing.T) {
	p := startPrivate(t)
	for _, tags := range []string{"null", "[]", "[[]]", `[["d"]]`} {
		evt := p.sign(nostr.GeneratePrivateKey(), 39000)
		_, err := p.db.Exec(`INSERT INTO event (id, pubkey, created_at, kind, tags, content, sig) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			evt.ID, evt.PubKey, evt.CreatedAt, evt.Kind, tags, evt.Content, evt.Sig)
		t.Logf("tags %s: stored %v (%v)", tags, err == nil, err)
		if err := storage.EnsureTombstoneTable(p.db); err != nil {
			t.Errorf("tags %s: the relay does not start: %v", tags, err)
		}
		if _, err := groups.LoadPrivate(context.Background(), p.db, func() {}); err != nil {
			t.Errorf("tags %s: the relay does not start: %v", tags, err)
		}
	}
}

func TestIdsOfGroupsHaveALimit(t *testing.T) {
	p := startPrivate(t)
	owner := nostr.GeneratePrivateKey()
	conn := p.connect(owner)
	id := func(n int) string {
		end := "-" + pub(owner)[:16] + "-01234567"
		return strings.Repeat("a", n-len(end)) + end
	}
	p.publish(conn, p.sign(owner, 39000, nostr.Tag{"d", id(200)}), p.sign(owner, 9, nostr.Tag{"h", id(200)}),
		p.sign(owner, 30023, nostr.Tag{"d", id(201)})) // no group
	tooLong := []*nostr.Event{p.sign(owner, 9, nostr.Tag{"h", id(201)}), p.sign(owner, 1, nostr.Tag{"h", "x"}, nostr.Tag{"h", id(201)})}
	for kind := 39000; kind <= 39009; kind++ {
		tooLong = append(tooLong, p.sign(owner, kind, nostr.Tag{"d", id(201)}))
	}
	for _, evt := range tooLong {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := conn.Publish(ctx, *evt); err == nil || !strings.Contains(err.Error(), "at most 200 characters") {
			t.Errorf("kind %d: %v", evt.Kind, err)
		}
		cancel()
	}
}
