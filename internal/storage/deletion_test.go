package storage_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

func (w *writePath) someoneElse() *writePath {
	other := w.dialAgain()
	other.sk = nostr.GeneratePrivateKey()
	return other
}

// However many events a deletion names, it is one commit: each commit waits for
// the disk, and fifty of them took 34 s on production.
func TestDeletionIsOneCommit(t *testing.T) {
	w := newWritePath(t, 0)
	var tags nostr.Tags
	for i := range 20 {
		note := w.event(1, int64(1000+i), nil)
		w.mustPublish(note)
		tags = append(tags, nostr.Tag{"e", note.ID})
	}
	page := w.event(30078, 1000, dTag("page"))
	w.mustPublish(page)
	list := w.event(10002, 1000, nil)
	w.mustPublish(list)
	noD := w.event(30078, 1000, nil)
	w.mustPublish(noD)
	kept := w.event(30078, 1000, dTag("kept"))
	w.mustPublish(kept)
	tags = append(tags,
		nostr.Tag{"a", "30078:" + page.PubKey + ":page"},
		nostr.Tag{"a", "10002:" + page.PubKey + ":"},
		nostr.Tag{"a", "30078:" + page.PubKey + ":"})
	del := w.event(5, 5000, tags)

	w.commits.n.Store(0)
	w.mustPublish(del)
	if got := w.commits.n.Load(); got != 1 {
		t.Errorf("%d commits, want 1", got)
	}
	if n := len(w.stored(1)) + len(w.stored(10002)); n != 0 {
		t.Errorf("%d named events still stored", n)
	}
	if got := w.stored(30078); len(got) != 1 || got[0] != kept.ID {
		t.Errorf("kind 30078 stored: %v, want only %s", got, kept.ID)
	}
	if got := w.stored(5); len(got) != 1 || got[0] != del.ID {
		t.Errorf("deletion stored: %v", got)
	}
	for _, evt := range []nostr.Event{page, list, noD} {
		if !w.tombstoned(evt.ID) {
			t.Errorf("kind %d has no tombstone", evt.Kind)
		}
		if ok, _ := w.publish(evt); ok {
			t.Errorf("kind %d came back", evt.Kind)
		}
	}
	// Sent again, as after a timeout: OK, and nothing changes.
	w.mustPublish(del)
}

// NIP-09: only a newer version survives a deletion by address.
func TestDeletionByAddressKeepsANewerVersion(t *testing.T) {
	w := newWritePath(t, 0)
	newer := w.event(30078, 3000, dTag("page"))
	w.mustPublish(newer)
	w.mustPublish(w.event(5, 2000, nostr.Tags{{"a", "30078:" + newer.PubKey + ":page"}}))
	if got := w.stored(30078); len(got) != 1 {
		t.Errorf("stored: %v", got)
	}
}

// Names the relay does not hold, other people's events and nonsense are passed
// over; the author's own events go, and the answer is OK.
func TestDeletionPassesOverWhatIsNotTheAuthors(t *testing.T) {
	w := newWritePath(t, 0)
	bob := w.someoneElse()
	theirs := bob.event(1, 1000, nil)
	bob.mustPublish(theirs)
	theirPage := bob.event(30078, 1000, dTag("page"))
	bob.mustPublish(theirPage)
	mine := w.event(1, 1000, nil)
	w.mustPublish(mine)
	unknown := w.event(1, 1001, nil)
	oldDeletion := w.event(5, 1500, nostr.Tags{{"e", strings.Repeat("0", 64)}})
	w.mustPublish(oldDeletion)

	w.mustPublish(w.event(5, 2000, nostr.Tags{
		{"e", theirs.ID}, {"a", "30078:" + theirPage.PubKey + ":page"}, {"e", unknown.ID},
		{"e", "not an id"}, {"e"}, {"a", "x"}, {"a", "99999999999:" + mine.PubKey + ":page"}, {"a", "1:" + mine.PubKey + ":"},
		{"e", oldDeletion.ID}, {"e", mine.ID},
	}))
	if got := w.stored(1); len(got) != 0 {
		t.Errorf("the author's event is still stored: %v", got)
	}
	if len(bob.stored(1)) != 1 || len(bob.stored(30078)) != 1 {
		t.Error("someone else's event was deleted")
	}
	if len(w.stored(5)) != 2 {
		t.Error("a deletion deleted a deletion, which would let its events come back")
	}
	if ok, _ := w.publish(unknown); ok {
		t.Error("an event deleted before it arrived was accepted")
	}
	// Naming an event must not keep its author from publishing it.
	later := bob.event(1, 1002, nil)
	w.mustPublish(w.event(5, 2001, nostr.Tags{{"e", later.ID}, {"a", "30078:" + theirPage.PubKey + ":draft"}}))
	bob.mustPublish(later)
	bob.mustPublish(bob.event(30078, 1000, dTag("draft")))
	if len(bob.stored(1)) != 2 || len(bob.stored(30078)) != 2 {
		t.Error("a stranger's deletion kept an author from publishing")
	}
}

// Past the budget nothing is deleted, the deletion is not stored, and the
// client is told to try again.
func TestAbandonedDeletionChangesNothing(t *testing.T) {
	w := newWritePath(t, 300*time.Millisecond)
	a, b := w.event(1, 1000, nil), w.event(1, 1001, nil)
	w.mustPublish(a)
	w.mustPublish(b)
	blocker, err := w.admin.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(`SELECT id FROM event WHERE id = $1 FOR UPDATE`, b.ID); err != nil {
		t.Fatal(err)
	}
	del := w.event(5, 2000, nostr.Tags{{"e", a.ID}, {"e", b.ID}})
	if ok, reason := w.publish(del); ok || !strings.Contains(reason, "try again") {
		t.Fatalf("OK=%v %q, want a try-again refusal", ok, reason)
	}
	_ = blocker.Rollback()
	time.Sleep(300 * time.Millisecond)
	if len(w.stored(1)) != 2 || len(w.stored(5)) != 0 || w.tombstoned(a.ID) {
		t.Error("an abandoned deletion changed something")
	}
	w.mustPublish(del)
	if len(w.stored(1)) != 0 {
		t.Error("the repeated deletion left events")
	}
}

// A deletion that fails says so, without the database's own words.
func TestFailedDeletionIsNotOK(t *testing.T) {
	w := newWritePath(t, 0)
	note := w.event(1, 1000, nil)
	w.mustPublish(note)
	if _, err := w.admin.Exec(`ALTER TABLE deleted_event ADD CONSTRAINT no CHECK (kind <> 1)`); err != nil {
		t.Fatal(err)
	}
	ok, reason := w.publish(w.event(5, 2000, nostr.Tags{{"e", note.ID}}))
	if ok || !strings.HasPrefix(reason, "error: ") || !strings.Contains(reason, "try again") || strings.Contains(reason, "pq") {
		t.Errorf("OK=%v %q", ok, reason)
	}
	if len(w.stored(1)) != 1 || len(w.stored(5)) != 0 {
		t.Error("a failed deletion changed something")
	}
}

// The write checks come first: a refused deletion deletes nothing.
func TestRefusedDeletionDeletesNothing(t *testing.T) {
	w := newWritePath(t, 0)
	note := w.event(1, 1000, nil)
	w.mustPublish(note)
	del := w.event(5, 2000, nostr.Tags{{"e", note.ID}})
	if _, err := w.admin.Exec(`INSERT INTO deleted_event VALUES ($1, 5, 0)`, del.ID); err != nil {
		t.Fatal(err)
	}
	if ok, _ := w.publish(del); ok {
		t.Fatal("the check did not refuse it")
	}
	if len(w.stored(1)) != 1 {
		t.Error("a refused deletion deleted its events")
	}
}

func TestDeletionNamesAreLimited(t *testing.T) {
	w := newWritePath(t, 0)
	tags := nostr.Tags{}
	for i := range 1000 {
		tags = append(tags, nostr.Tag{"e", fmt.Sprintf("%064x", i)})
	}
	w.mustPublish(w.event(5, 2000, tags))
	ok, reason := w.publish(w.event(5, 2001, append(tags, nostr.Tag{"e", fmt.Sprintf("%064x", 1000)})))
	if ok || reason != "invalid: a deletion can name at most 1000 events" {
		t.Errorf("OK=%v %q", ok, reason)
	}
}

// The OK says what a deletion did not delete, and says nothing if it did all.
func TestDeletionSaysWhatItPassedOver(t *testing.T) {
	w := newWritePath(t, time.Minute)
	bob := w.someoneElse()
	theirs := bob.event(1, 1000, nil)
	bob.mustPublish(theirs)
	page := w.event(30078, 1000, dTag("page"))
	w.mustPublish(page)
	byBoth := nostr.Tags{{"e", page.ID}, {"a", "30078:" + page.PubKey + ":page"}}
	if ok, text := w.publish(w.event(5, 2000, byBoth)); !ok || text != "" {
		t.Errorf("all deleted: OK=%v %q", ok, text)
	}
	note := w.event(1, 1000, nil)
	w.mustPublish(note)
	del := w.event(5, 2001, nostr.Tags{{"e", note.ID}, {"e", note.ID}, {"e", theirs.ID}, {"a", "30078:" + page.PubKey + ":gone"}})
	if ok, text := w.publish(del); !ok || text != "1 of 3 deleted, 2 not found or not yours" {
		t.Errorf("OK=%v %q", ok, text)
	}
	// Sent again, nothing is left to delete, but that is no failure.
	if ok, text := w.publish(del); !ok || strings.Contains(text, "deleted") {
		t.Errorf("repeated: OK=%v %q", ok, text)
	}
}

// Whoever handed a group over cannot take it back by deleting the hand-over,
// by its id or its address.
func TestAHandOverIsNotDeleted(t *testing.T) {
	w := newWritePath(t, 0)
	handOver := w.event(39000, 1000, nostr.Tags{{"d", "g"}, {"transfer-to", strings.Repeat("b", 64)}})
	w.mustPublish(handOver)
	own := w.event(39000, 1000, nostr.Tags{{"d", "own"}, {"name", "x"}})
	w.mustPublish(own)
	at := int64(2000)
	for _, tag := range []nostr.Tag{{"e", handOver.ID}, {"a", "39000:" + handOver.PubKey + ":g"}} {
		at++
		ok, text := w.publish(w.event(5, at, nostr.Tags{tag}))
		if !ok || text != "0 of 1 deleted, 1 kept: a group that was handed over stays so" {
			t.Errorf("%s: OK=%v %q", tag[0], ok, text)
		}
	}
	w.mustPublish(w.event(5, 3000, nostr.Tags{{"a", "39000:" + own.PubKey + ":own"}}))
	if got := w.stored(39000); len(got) != 1 || got[0] != handOver.ID {
		t.Errorf("stored %v, want only the hand-over", got)
	}
}
