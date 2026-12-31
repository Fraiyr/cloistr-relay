package groups

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

// metadataEvt builds a test event for the resolver tests.
func metadataEvt(kind int, pubkey string, dTag string, createdAt nostr.Timestamp, extraTags ...nostr.Tag) *nostr.Event {
	tags := nostr.Tags{nostr.Tag{"d", dTag}}
	tags = append(tags, extraTags...)
	return &nostr.Event{
		Kind:      kind,
		PubKey:    pubkey,
		CreatedAt: createdAt,
		Tags:      tags,
		ID:        pubkey[:8] + fmt.Sprintf("-%d-%d", kind, createdAt),
	}
}

// --- ResolveOwner ---

func TestResolveOwner_GenesisOwner(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != owner {
		t.Errorf("expected owner %s, got %s", owner, got)
	}
}

func TestResolveOwner_LegacyDtag(t *testing.T) {
	store := newMockStore()

	got, err := ResolveOwner(context.Background(), store, "test-project-t9mn5b1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "" {
		t.Errorf("legacy d-tag should return empty owner, got %q", got)
	}
}

func TestResolveOwner_NoEventsInStore(t *testing.T) {
	store := newMockStore()
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "prefix:abcdef0123456789" {
		t.Errorf("expected prefix:abcdef0123456789, got %q", got)
	}
}

func TestResolveOwner_SingleTransfer(t *testing.T) {
	store := newMockStore()
	owner1 := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	owner2 := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner1, dtag, 1000,
		nostr.Tag{"transfer-to", owner2},
	))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != owner2 {
		t.Errorf("expected transferred owner %s, got %s", owner2, got)
	}
}

func TestResolveOwner_MultiHopTransfer(t *testing.T) {
	store := newMockStore()
	o1 := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	o2 := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	o3 := "dddd000000000000" + "eeee111122223333eeee111122223333eeee111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, o1, dtag, 1000, nostr.Tag{"transfer-to", o2}))
	store.addEvent(metadataEvt(39000, o2, dtag, 2000, nostr.Tag{"transfer-to", o3}))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != o3 {
		t.Errorf("expected o3 %s, got %s", o3, got)
	}
}

// The relay keeps one kind 39000 per person: each case lists what is stored.
func TestResolveOwner_HandedBack(t *testing.T) {
	a := "abcdef0123456789" + strings.Repeat("a", 48)
	b := strings.Repeat("b", 64)
	c := strings.Repeat("c", 64)
	to := func(pk string) nostr.Tag { return nostr.Tag{"transfer-to", pk} }
	name := nostr.Tag{"name", "x"}
	type step struct {
		by  string
		at  nostr.Timestamp
		tag nostr.Tag
	}
	for _, tc := range []struct {
		name   string
		stored []step
		want   string
	}{
		{"handed back", []step{{a, 1000, to(b)}, {b, 2000, to(a)}}, a},
		{"handed back, then renamed", []step{{b, 2000, to(a)}, {a, 3000, name}}, a},
		{"a second time to the same person", []step{{b, 2000, to(a)}, {a, 3000, to(b)}}, b},
		{"and on from there", []step{{a, 3000, to(b)}, {b, 4000, to(c)}}, c},
		{"back from the third to the second", []step{{a, 1000, to(b)}, {b, 2000, to(c)}, {c, 3000, to(b)}}, b},
		{"and to the first", []step{{a, 1000, to(b)}, {b, 2000, to(c)}, {c, 3000, to(a)}}, a},
		{"a step from before it was theirs", []step{{b, 500, to(c)}, {a, 1000, to(b)}}, b},
		{"a step of the same second", []step{{a, 1000, to(b)}, {b, 1000, to(c)}}, b},
		{"not a key", []step{{a, 1000, to("npub1abc")}}, a},
		{"to oneself", []step{{a, 1000, to(a)}}, a},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dtag = "my-space-abcdef0123456789-a1b2c3d4"
			store := newMockStore()
			for _, s := range tc.stored {
				store.addEvent(metadataEvt(39000, s.by, dtag, s.at, s.tag))
			}
			got, err := ResolveOwner(context.Background(), store, dtag)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("owner is %.8s, want %.8s", got, tc.want)
			}
		})
	}
}

func TestResolveOwner_NoTransferTag(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Owner's 39000 with no transfer-to tag.
	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != owner {
		t.Errorf("expected owner %s (no transfer), got %s", owner, got)
	}
}

// --- IsAuthorizedMetadataWriter ---

func TestIsAuthorizedMetadataWriter_OwnerAllKinds(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	for _, kind := range []int{39000, 39001, 39002, 39003, 39009} {
		ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, kind, owner)
		if err != nil {
			t.Fatalf("kind %d: unexpected error: %v", kind, err)
		}
		if !ok {
			t.Errorf("kind %d: owner should be authorized", kind)
		}
	}
}

func TestIsAuthorizedMetadataWriter_NonOwnerRefused(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	stranger := "ffff000000000000" + "111122223333444411112222333344441111222233334444"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	for _, kind := range []int{39000, 39001, 39003} {
		ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, kind, stranger)
		if err != nil {
			t.Fatalf("kind %d: unexpected error: %v", kind, err)
		}
		if ok {
			t.Errorf("kind %d: stranger should be refused", kind)
		}
	}
}

func TestIsAuthorizedMetadataWriter_DelegatedAdmin39002(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	admin := "dddd000000000000" + "aaaa111122223333aaaa111122223333aaaa111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))
	store.addEvent(metadataEvt(39001, owner, dtag, 1001,
		nostr.Tag{"p", admin, "admin", "add-user", "remove-user"},
	))

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39002, admin)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Error("delegated admin with add-user should be authorized for 39002")
	}
}

func TestIsAuthorizedMetadataWriter_DelegatedAdminRefused39001(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	admin := "dddd000000000000" + "aaaa111122223333aaaa111122223333aaaa111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))
	store.addEvent(metadataEvt(39001, owner, dtag, 1001,
		nostr.Tag{"p", admin, "admin", "add-user", "remove-user"},
	))

	// Delegated admin should NOT be allowed to publish 39001 (admin list).
	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39001, admin)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("delegated admin should NOT be authorized for 39001 (admin list is owner-only)")
	}
}

func TestIsAuthorizedMetadataWriter_NoDelegation(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	random := "eeee000000000000" + "ffff111122223333ffff111122223333ffff111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))
	// No 39001 at all.

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39002, random)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("random pubkey should be refused for 39002 with no admin list")
	}
}

func TestIsAuthorizedMetadataWriter_LegacyNoEventsRejects(t *testing.T) {
	store := newMockStore()

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, "test-77qwa6p", 39000, "anyone")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("legacy d-tag with no 39000 events should reject (no ownership to verify)")
	}
}

func TestIsAuthorizedMetadataWriter_LegacyOwnerAllowed(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "test-77qwa6p"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39000, owner)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Error("legacy d-tag owner (earliest 39000 author) should be authorized")
	}
}

func TestIsAuthorizedMetadataWriter_LegacyNonOwnerRejected(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	stranger := "ffff000000000000" + "111122223333444411112222333344441111222233334444"
	dtag := "test-77qwa6p"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39000, stranger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("stranger should be rejected for legacy d-tag group")
	}
}

func TestIsAuthorizedMetadataWriter_GenesisPrefix(t *testing.T) {
	store := newMockStore() // empty
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	stranger := "ffff000000000000" + "111122223333444411112222333344441111222233334444"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39000, owner)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Error("genesis owner (prefix match, no store events) should be authorized")
	}

	ok, err = IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39000, stranger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("stranger should be refused even with empty store")
	}
}

// --- latestEventFrom ---

func TestLatestEventFrom_SortsByCreatedAtDesc(t *testing.T) {
	pk := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	events := []*nostr.Event{
		{PubKey: pk, CreatedAt: 100, ID: "aaa"},
		{PubKey: pk, CreatedAt: 300, ID: "bbb"},
		{PubKey: pk, CreatedAt: 200, ID: "ccc"},
	}
	got := latestEventFrom(events, pk, notTransferred)
	if got.ID != "bbb" {
		t.Errorf("expected event bbb (highest created_at), got %s", got.ID)
	}
}

func TestLatestEventFrom_TiebreakByID(t *testing.T) {
	pk := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	events := []*nostr.Event{
		{PubKey: pk, CreatedAt: 100, ID: "aaa"},
		{PubKey: pk, CreatedAt: 100, ID: "zzz"},
		{PubKey: pk, CreatedAt: 100, ID: "mmm"},
	}
	got := latestEventFrom(events, pk, notTransferred)
	if got.ID != "zzz" {
		t.Errorf("expected event zzz (highest ID tiebreak), got %s", got.ID)
	}
}

func TestLatestEventFrom_NoCandidates(t *testing.T) {
	events := []*nostr.Event{
		{PubKey: "other", CreatedAt: 100, ID: "aaa"},
	}
	got := latestEventFrom(events, "nobody", notTransferred)
	if got != nil {
		t.Errorf("expected nil for no candidates, got %v", got)
	}
}

// --- getTagValue ---

func TestGetTagValue_Found(t *testing.T) {
	evt := &nostr.Event{
		Tags: nostr.Tags{
			nostr.Tag{"d", "my-group"},
			nostr.Tag{"transfer-to", "successor-pk"},
		},
	}
	got := getTagValue(evt, "transfer-to")
	if got != "successor-pk" {
		t.Errorf("expected successor-pk, got %q", got)
	}
}

func TestGetTagValue_NotFound(t *testing.T) {
	evt := &nostr.Event{
		Tags: nostr.Tags{nostr.Tag{"d", "my-group"}},
	}
	got := getTagValue(evt, "transfer-to")
	if got != "" {
		t.Errorf("expected empty, got %q", got)
	}
}

func TestGetTagValue_ShortTag(t *testing.T) {
	evt := &nostr.Event{
		Tags: nostr.Tags{nostr.Tag{"d"}}, // only key, no value
	}
	got := getTagValue(evt, "d")
	if got != "" {
		t.Errorf("expected empty for single-element tag, got %q", got)
	}
}

// --- Legacy d-tag ownership resolution ---

func TestResolveOwner_LegacyWithEvents(t *testing.T) {
	store := newMockStore()
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	dtag := "test-project-t9mn5b1"

	store.addEvent(metadataEvt(39000, owner, dtag, 1000))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != owner {
		t.Errorf("expected owner %s for legacy d-tag, got %s", owner, got)
	}
}

func TestResolveOwner_LegacyMultipleAuthorsUsesEarliest(t *testing.T) {
	store := newMockStore()
	realOwner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	latecomer := "ffff000000000000" + "111122223333444411112222333344441111222233334444"
	dtag := "test-project-t9mn5b1"

	store.addEvent(metadataEvt(39000, realOwner, dtag, 1000))
	store.addEvent(metadataEvt(39000, latecomer, dtag, 2000))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != realOwner {
		t.Errorf("expected earliest author %s, got %s", realOwner, got)
	}
}

func TestResolveOwner_LegacyWithTransfer(t *testing.T) {
	store := newMockStore()
	owner1 := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	owner2 := "bbbb000000000000" + "cccc111122223333cccc111122223333cccc111122223333"
	dtag := "my-group-3cxnejl"

	store.addEvent(metadataEvt(39000, owner1, dtag, 1000,
		nostr.Tag{"transfer-to", owner2},
	))

	got, err := ResolveOwner(context.Background(), store, dtag)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != owner2 {
		t.Errorf("expected transferred owner %s, got %s", owner2, got)
	}
}

func TestEarliestEvent_Basic(t *testing.T) {
	events := []*nostr.Event{
		{CreatedAt: 300, ID: "aaa"},
		{CreatedAt: 100, ID: "bbb"},
		{CreatedAt: 200, ID: "ccc"},
	}
	got := earliestEvent(events)
	if got.ID != "bbb" {
		t.Errorf("expected event bbb (lowest created_at), got %s", got.ID)
	}
}

func TestEarliestEvent_TiebreakByID(t *testing.T) {
	events := []*nostr.Event{
		{CreatedAt: 100, ID: "zzz"},
		{CreatedAt: 100, ID: "aaa"},
		{CreatedAt: 100, ID: "mmm"},
	}
	got := earliestEvent(events)
	if got.ID != "aaa" {
		t.Errorf("expected event aaa (lowest ID tiebreak), got %s", got.ID)
	}
}

func TestEarliestEvent_Nil(t *testing.T) {
	got := earliestEvent(nil)
	if got != nil {
		t.Errorf("expected nil for empty slice, got %v", got)
	}
}

// --- Space admin tag format (permissions at index 2, no role label) ---

func TestIsAuthorizedMetadataWriter_SpaceTagFormats(t *testing.T) {
	owner := "abcdef0123456789" + "000011112222333300001111222233330000111122223333"
	admin := "dddd000000000000" + "aaaa111122223333aaaa111122223333aaaa111122223333"
	dtag := "my-space-abcdef0123456789-a1b2c3d4"

	// Space's buildAdminTags writes ["p", pubkey, ...permissions] with no
	// role label. These are the shapes that appear in production.
	cases := []struct {
		name    string
		tag     nostr.Tag
		allowed bool
	}{
		{"space: both member perms",
			nostr.Tag{"p", admin, "add-user", "remove-user"}, true},
		{"space: add-user only",
			nostr.Tag{"p", admin, "add-user"}, true},
		{"space: remove-user only",
			nostr.Tag{"p", admin, "remove-user"}, true},
		{"space: member perms plus extras",
			nostr.Tag{"p", admin, "add-user", "remove-user", "edit-metadata"}, true},
		{"nip29 shape with role label",
			nostr.Tag{"p", admin, "admin", "add-user", "remove-user"}, true},
		{"only edit-metadata (no member write perm)",
			nostr.Tag{"p", admin, "edit-metadata"}, false},
	}

	for _, c := range cases {
		store := newMockStore()
		store.addEvent(metadataEvt(39000, owner, dtag, 1000))
		store.addEvent(metadataEvt(39001, owner, dtag, 1001, c.tag))

		ok, err := IsAuthorizedMetadataWriter(context.Background(), store, dtag, 39002, admin)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", c.name, err)
		}
		if ok != c.allowed {
			if c.allowed {
				t.Errorf("%s: expected admin to be authorized for 39002, but was refused", c.name)
			} else {
				t.Errorf("%s: expected admin to be refused for 39002, but was authorized", c.name)
			}
		}
	}
}

func TestKeepHandOver(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	handOver := metadataEvt(39000, a, "g", 1000, nostr.Tag{"transfer-to", b})
	details := metadataEvt(39000, a, "g", 1000, nostr.Tag{"name", "x"})
	for _, tc := range []struct {
		target *nostr.Event
		by     string
		want   bool
	}{{handOver, a, false}, {details, a, true}, {details, b, false}} {
		if got, msg := KeepHandOver(context.Background(), tc.target, &nostr.Event{Kind: 5, PubKey: tc.by}); got != tc.want {
			t.Errorf("%v by %.4s: %v (%s)", tc.target.Tags, tc.by, got, msg)
		}
	}
}
