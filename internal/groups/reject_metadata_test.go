package groups

import (
	"context"
	"fmt"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

// mockStore is a test double for EventQuerier. It returns events from an
// in-memory map keyed by "{kind}:{d-tag}".
type mockStore struct {
	events map[string][]*nostr.Event
}

func newMockStore() *mockStore {
	return &mockStore{events: make(map[string][]*nostr.Event)}
}

func (m *mockStore) addEvent(evt *nostr.Event) {
	dTag := evt.Tags.GetD()
	key := fmt.Sprintf("%d:%s", evt.Kind, dTag)
	m.events[key] = append(m.events[key], evt)
}

func (m *mockStore) QueryEvents(_ context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	ch := make(chan *nostr.Event)
	go func() {
		defer close(ch)
		for _, kind := range filter.Kinds {
			dTags := filter.Tags["d"]
			for _, dTag := range dTags {
				key := fmt.Sprintf("%d:%s", kind, dTag)
				for _, evt := range m.events[key] {
					ch <- evt
				}
			}
		}
	}()
	return ch, nil
}

// --- Helper to build test events ---

func metadataEvent(kind int, pubkey string, dTag string, createdAt nostr.Timestamp, extraTags ...nostr.Tag) *nostr.Event {
	tags := nostr.Tags{nostr.Tag{"d", dTag}}
	tags = append(tags, extraTags...)
	return &nostr.Event{
		Kind:      kind,
		PubKey:    pubkey,
		CreatedAt: createdAt,
		Tags:      tags,
		ID:        pubkey[:8] + fmt.Sprintf("-%d-%d", kind, createdAt), // deterministic for tiebreak
	}
}

// ============================================================
// Tests with nil store (prefix-only fallback)
// ============================================================

func TestRejectExternalMetadata_BlocksMetadataKinds(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	// Events with no d-tag are rejected (malformed addressable event).
	metadataKinds := []int{39000, 39001, 39002, 39003, 39009}
	for _, kind := range metadataKinds {
		event := &nostr.Event{Kind: kind, PubKey: "external-user"}
		blocked, msg := reject(context.Background(), event)
		if !blocked {
			t.Errorf("kind %d from external user (no d-tag) should be rejected", kind)
		}
		if msg == "" {
			t.Errorf("kind %d rejection should include a message", kind)
		}
	}
}

func TestRejectExternalMetadata_AllowsRelayPubkey(t *testing.T) {
	relayPK := "relay-pubkey-hex"
	reject := RejectExternalMetadata(relayPK, nil)

	metadataKinds := []int{39000, 39001, 39002, 39003}
	for _, kind := range metadataKinds {
		event := &nostr.Event{Kind: kind, PubKey: relayPK}
		blocked, _ := reject(context.Background(), event)
		if blocked {
			t.Errorf("kind %d from relay's own pubkey should be allowed", kind)
		}
	}
}

func TestRejectExternalMetadata_IgnoresNonMetadataKinds(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	normalKinds := []int{1, 9, 9000, 9007, 30023, 38999, 39010}
	for _, kind := range normalKinds {
		event := &nostr.Event{Kind: kind, PubKey: "anyone"}
		blocked, _ := reject(context.Background(), event)
		if blocked {
			t.Errorf("kind %d should not be blocked by metadata rejection", kind)
		}
	}
}

func TestRejectExternalMetadata_EmptyRelayPubkey(t *testing.T) {
	reject := RejectExternalMetadata("", nil)

	event := &nostr.Event{Kind: 39000, PubKey: "anyone"}
	blocked, _ := reject(context.Background(), event)
	if !blocked {
		t.Error("kind 39000 should be rejected even with empty relay pubkey")
	}
}

func TestRejectExternalMetadata_OwnerAllowed(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	ownerPubkey := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	event := &nostr.Event{
		Kind:   39000,
		PubKey: ownerPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", "my-space-abcdef0123456789-a1b2c3d4"}},
	}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("owner should be allowed to publish kind 39000, got blocked: %s", msg)
	}
}

func TestRejectExternalMetadata_NonOwnerBlocked(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	attackerPubkey := "ffff000000000000" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	event := &nostr.Event{
		Kind:   39000,
		PubKey: attackerPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", "my-space-abcdef0123456789-a1b2c3d4"}},
	}
	blocked, msg := reject(context.Background(), event)
	if !blocked {
		t.Error("non-owner should be blocked from publishing kind 39000")
	}
	if msg == "" {
		t.Error("rejection message should not be empty")
	}
}

func TestRejectExternalMetadata_LegacyDtagAllowed(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	legacyTags := []string{
		"test-project-t9mn5b1",
		"my-group-3cxnejl",
		"test-77qwa6p",
		"simple",
	}
	for _, dtag := range legacyTags {
		event := &nostr.Event{
			Kind:   39000,
			PubKey: "anyone",
			Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
		}
		blocked, msg := reject(context.Background(), event)
		if blocked {
			t.Errorf("legacy d-tag %q should be allowed through, got blocked: %s", dtag, msg)
		}
	}
}

func TestRejectExternalMetadata_NoDtagRejected(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	event := &nostr.Event{
		Kind:   39001,
		PubKey: "anyone",
		Tags:   nostr.Tags{},
	}
	blocked, msg := reject(context.Background(), event)
	if !blocked {
		t.Error("metadata event with no d-tag should be rejected")
	}
	if msg == "" {
		t.Error("rejection message should not be empty")
	}
}

func TestRejectExternalMetadata_AllMetadataKindsOwnerChecked(t *testing.T) {
	reject := RejectExternalMetadata("relay-pubkey-hex", nil)

	ownerPubkey := "1234567890abcdef" + "fedcba0987654321fedcba0987654321fedcba0987654321"
	attackerPubkey := "eeeeeeeeeeeeeeee" + "dddddddddddddddddddddddddddddddddddddddddddddddd"
	dtag := "chat-room-1234567890abcdef-deadbeef"

	metadataKinds := []int{39000, 39001, 39002, 39003, 39009}
	for _, kind := range metadataKinds {
		ownerEvent := &nostr.Event{
			Kind:   kind,
			PubKey: ownerPubkey,
			Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
		}
		blocked, msg := reject(context.Background(), ownerEvent)
		if blocked {
			t.Errorf("kind %d: owner should be allowed, got blocked: %s", kind, msg)
		}

		attackerEvent := &nostr.Event{
			Kind:   kind,
			PubKey: attackerPubkey,
			Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
		}
		blocked, _ = reject(context.Background(), attackerEvent)
		if !blocked {
			t.Errorf("kind %d: non-owner should be blocked", kind)
		}
	}
}

func TestOwnerPattern_Matches(t *testing.T) {
	cases := []struct {
		dtag   string
		match  bool
		prefix string
	}{
		{"my-space-abcdef0123456789-a1b2c3d4", true, "abcdef0123456789"},
		{"a-b-c-1234567890abcdef-deadbeef", true, "1234567890abcdef"},
		{"test-project-t9mn5b1", false, ""},
		{"my-group-3cxnejl", false, ""},
		{"test-77qwa6p", false, ""},
		{"simple", false, ""},
		{"", false, ""},
		{"space-abcdef01234567-a1b2c3d4", false, ""},
	}

	for _, c := range cases {
		match := ownerPattern.FindStringSubmatch(c.dtag)
		if c.match && match == nil {
			t.Errorf("ownerPattern should match %q but did not", c.dtag)
		} else if !c.match && match != nil {
			t.Errorf("ownerPattern should NOT match %q but got %v", c.dtag, match)
		} else if c.match && match[1] != c.prefix {
			t.Errorf("ownerPattern on %q: expected prefix %q, got %q", c.dtag, c.prefix, match[1])
		}
	}
}

// ============================================================
// Tests with mock store (full ownership resolution)
// ============================================================

// REQUIRED TEST 1: Delegated admin's 39002 is ACCEPTED when owner's
// 39001 grants add-user.
func TestRejectExternalMetadata_DelegatedAdminMemberWrite(t *testing.T) {
	store := newMockStore()
	ownerPubkey := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	adminPubkey := "dddd000000000000" + "aaaa111122223333aaaa111122223333aaaa111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Owner's 39000 (establishes ownership).
	store.addEvent(metadataEvent(39000, ownerPubkey, dtag, 1000))

	// Owner's 39001 (admin list) grants add-user and remove-user (Space format, no role label).
	store.addEvent(metadataEvent(39001, ownerPubkey, dtag, 1001,
		nostr.Tag{"p", adminPubkey, "add-user", "remove-user"},
	))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Delegated admin publishing 39002 should be ACCEPTED.
	event := &nostr.Event{
		Kind:   39002,
		PubKey: adminPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("delegated admin with add-user should be allowed to publish 39002, got blocked: %s", msg)
	}
}

// REQUIRED TEST 2: Transferred owner's 39001 is ACCEPTED.
func TestRejectExternalMetadata_TransferredOwnerAccepted(t *testing.T) {
	store := newMockStore()
	originalOwner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	successor := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Original owner's 39000 with transfer-to tag.
	store.addEvent(metadataEvent(39000, originalOwner, dtag, 1000,
		nostr.Tag{"transfer-to", successor},
	))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Successor publishing 39001 should be ACCEPTED.
	event := &nostr.Event{
		Kind:   39001,
		PubKey: successor,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("transferred owner should be allowed to publish 39001, got blocked: %s", msg)
	}
}

// REQUIRED TEST 3: Original owner's 39001 is REFUSED after transferring away.
func TestRejectExternalMetadata_OriginalOwnerRefusedAfterTransfer(t *testing.T) {
	store := newMockStore()
	originalOwner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	successor := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Original owner's 39000 with transfer-to tag.
	store.addEvent(metadataEvent(39000, originalOwner, dtag, 1000,
		nostr.Tag{"transfer-to", successor},
	))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Original owner publishing 39001 after transfer should be REFUSED.
	event := &nostr.Event{
		Kind:   39001,
		PubKey: originalOwner,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, _ := reject(context.Background(), event)
	if !blocked {
		t.Error("original owner should be refused 39001 after transferring ownership")
	}
}

// REQUIRED TEST 4: A pubkey with no grant publishing 39002 is REFUSED.
func TestRejectExternalMetadata_UnauthorizedMemberWriteRefused(t *testing.T) {
	store := newMockStore()
	ownerPubkey := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	randomPubkey := "eeee000000000000" + "ffff111122223333ffff111122223333ffff111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Owner's 39000 (establishes ownership).
	store.addEvent(metadataEvent(39000, ownerPubkey, dtag, 1000))

	// Owner's 39001 with NO grant for randomPubkey.
	store.addEvent(metadataEvent(39001, ownerPubkey, dtag, 1001,
		nostr.Tag{"p", "someotherpubkey1" + "222233334444555522223333444455552222333344445555", "admin", "add-user"},
	))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Random pubkey publishing 39002 should be REFUSED.
	event := &nostr.Event{
		Kind:   39002,
		PubKey: randomPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, _ := reject(context.Background(), event)
	if !blocked {
		t.Error("pubkey with no grant should be refused 39002")
	}
}

// ============================================================
// Additional store-backed tests
// ============================================================

func TestRejectExternalMetadata_MultiHopTransfer(t *testing.T) {
	store := newMockStore()
	owner1 := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	owner2 := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	owner3 := "dddd000000000000" + "eeee111122223333eeee111122223333eeee111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// owner1 -> owner2
	store.addEvent(metadataEvent(39000, owner1, dtag, 1000,
		nostr.Tag{"transfer-to", owner2},
	))
	// owner2 -> owner3
	store.addEvent(metadataEvent(39000, owner2, dtag, 2000,
		nostr.Tag{"transfer-to", owner3},
	))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// owner3 is the current owner.
	event := &nostr.Event{Kind: 39000, PubKey: owner3, Tags: nostr.Tags{nostr.Tag{"d", dtag}}}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("owner3 (end of transfer chain) should be allowed, got blocked: %s", msg)
	}

	// owner1 and owner2 are no longer owners.
	for _, pk := range []string{owner1, owner2} {
		event := &nostr.Event{Kind: 39000, PubKey: pk, Tags: nostr.Tags{nostr.Tag{"d", dtag}}}
		blocked, _ := reject(context.Background(), event)
		if !blocked {
			t.Errorf("previous owner %s should be refused after transfer chain", pk[:16])
		}
	}
}

// A hands the group to B, who hands it back: A writes again and B no longer
// does. The admin A named before is not one again until A names them again.
func TestRejectExternalMetadata_HandedBack(t *testing.T) {
	ownerA := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	ownerB := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	admin := "dddd000000000000" + "aaaa111122223333aaaa111122223333aaaa111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"
	names := nostr.Tag{"p", admin, "add-user"}

	store := newMockStore()
	store.addEvent(metadataEvent(39001, ownerA, dtag, 900, names))
	store.addEvent(metadataEvent(39000, ownerA, dtag, 1000, nostr.Tag{"transfer-to", ownerB}))
	store.addEvent(metadataEvent(39000, ownerB, dtag, 2000, nostr.Tag{"transfer-to", ownerA}))
	reject := RejectExternalMetadata("relay-pubkey", store)
	check := func(kind int, pubkey string, want bool) {
		t.Helper()
		blocked, msg := reject(context.Background(), &nostr.Event{Kind: kind, PubKey: pubkey, Tags: nostr.Tags{{"d", dtag}}})
		if blocked == want {
			t.Errorf("kind %d by %.4s: blocked=%v (%s)", kind, pubkey, blocked, msg)
		}
	}
	for _, kind := range []int{39000, 39001, 39002} {
		check(kind, ownerA, true)
		check(kind, ownerB, false)
	}
	check(39002, admin, false)

	// A edits the group, which replaces A's own hand-over to B.
	edited := newMockStore()
	edited.addEvent(metadataEvent(39001, ownerA, dtag, 900, names))
	edited.addEvent(metadataEvent(39000, ownerB, dtag, 2000, nostr.Tag{"transfer-to", ownerA}))
	edited.addEvent(metadataEvent(39000, ownerA, dtag, 3000, nostr.Tag{"name", "x"}))
	reject = RejectExternalMetadata("relay-pubkey", edited)
	check(39000, ownerA, true)
	check(39000, ownerB, false)
	check(39002, admin, false)

	edited.addEvent(metadataEvent(39001, ownerA, dtag, 3100, names))
	check(39002, admin, true)
}

func TestRejectExternalMetadata_OwnerCanPublishMemberList(t *testing.T) {
	store := newMockStore()
	ownerPubkey := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvent(39000, ownerPubkey, dtag, 1000))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Owner should be able to publish 39002 directly.
	event := &nostr.Event{
		Kind:   39002,
		PubKey: ownerPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("owner should be allowed to publish 39002, got blocked: %s", msg)
	}
}

// Store-backed legacy d-tag tests: ownership is resolved from earliest 39000.
func TestRejectExternalMetadata_LegacyOwnerProtectedWithStore(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	attacker := "ffff000000000000" + "111122223333444411112222333344441111222233334444"
	dtag := "test-project-t9mn5b1"

	// Owner published a 39000 for this legacy group.
	store.addEvent(metadataEvent(39000, owner, dtag, 1000))

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Owner is allowed.
	event := &nostr.Event{Kind: 39000, PubKey: owner, Tags: nostr.Tags{nostr.Tag{"d", dtag}}}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("legacy d-tag owner should be allowed with store, got blocked: %s", msg)
	}

	// Attacker is rejected.
	event2 := &nostr.Event{Kind: 39000, PubKey: attacker, Tags: nostr.Tags{nostr.Tag{"d", dtag}}}
	blocked, _ = reject(context.Background(), event2)
	if !blocked {
		t.Error("non-owner should be rejected for legacy d-tag group with store")
	}
}

func TestRejectExternalMetadata_LegacyNoEventsInStoreRejected(t *testing.T) {
	store := newMockStore() // empty

	reject := RejectExternalMetadata("relay-pubkey", store)

	// With a store but no 39000 events, legacy d-tag should be rejected.
	event := &nostr.Event{Kind: 39000, PubKey: "anyone", Tags: nostr.Tags{nostr.Tag{"d", "test-project-t9mn5b1"}}}
	blocked, _ := reject(context.Background(), event)
	if !blocked {
		t.Error("legacy d-tag with empty store should be rejected (no ownership to verify)")
	}
}

func TestRejectExternalMetadata_GenesisOwnerNoStoredEvents(t *testing.T) {
	store := newMockStore() // empty store

	ownerPubkey := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	reject := RejectExternalMetadata("relay-pubkey", store)

	// Genesis owner (no events in store yet, but prefix matches).
	event := &nostr.Event{
		Kind:   39000,
		PubKey: ownerPubkey,
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, msg := reject(context.Background(), event)
	if blocked {
		t.Errorf("genesis owner with matching prefix should be allowed even with empty store, got blocked: %s", msg)
	}

	// Non-owner should still be blocked.
	event2 := &nostr.Event{
		Kind:   39000,
		PubKey: "ffff000000000000" + "111122223333444411112222333344441111222233334444",
		Tags:   nostr.Tags{nostr.Tag{"d", dtag}},
	}
	blocked, _ = reject(context.Background(), event2)
	if !blocked {
		t.Error("non-owner should be blocked even with empty store")
	}
}

func TestRejectExternalMetadata_NoExpiration(t *testing.T) {
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	reject := RejectExternalMetadata("relay-pubkey", newMockStore())
	for kind, want := range map[int]bool{39000: true, 39001: true, 39002: true} {
		evt := &nostr.Event{Kind: kind, PubKey: owner, Tags: nostr.Tags{{"d", "my-space-abcdef0123456789-a1b2c3d4"}, {"expiration", "2000000000"}}}
		if blocked, msg := reject(context.Background(), evt); blocked != want {
			t.Errorf("kind %d: blocked=%v (%s)", kind, blocked, msg)
		}
	}
}

// anyD is a store that finds an event under each of its d tags, as the real
// one does.
type anyD []*nostr.Event

func (s anyD) QueryEvents(_ context.Context, f nostr.Filter) (chan *nostr.Event, error) {
	ch := make(chan *nostr.Event, len(s))
	for _, evt := range s {
		if f.Matches(evt) {
			ch <- evt
		}
	}
	close(ch)
	return ch, nil
}

func TestGroupEventsNameOneGroup(t *testing.T) {
	a := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	b := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	group, other := "my-space-abcdef0123456789-a1b2c3d4", "mine-abcdef0123456789-00000000"
	handOver := metadataEvent(39000, a, group, 1000, nostr.Tag{"transfer-to", b})
	// A's own group, with the one A handed over as a second name.
	both := metadataEvent(39000, a, other, 2000, nostr.Tag{"d", group})

	reject := RejectExternalMetadata("relay-pubkey", anyD{handOver})
	for kind := 39000; kind <= 39009; kind++ {
		for _, second := range []nostr.Tag{{"d", group}, {"d", other}, {"d", ""}, {"d"}} {
			evt := &nostr.Event{Kind: kind, PubKey: a, Tags: nostr.Tags{{"d", other}, second}}
			if blocked, _ := reject(context.Background(), evt); !blocked {
				t.Errorf("kind %d with a second d tag %v was accepted", kind, second)
			}
		}
	}
	if blocked, msg := reject(context.Background(), metadataEvent(39000, a, other, 2000)); blocked {
		t.Errorf("one d tag: %s", msg)
	}

	// One stored before that rule changes nothing.
	if owner, err := ResolveOwner(context.Background(), anyD{handOver, both}, group); err != nil || owner != b {
		t.Errorf("owner %s %v, want %s", owner, err, b)
	}
}
