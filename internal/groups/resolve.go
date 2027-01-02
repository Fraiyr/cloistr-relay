package groups

import (
	"context"
	"regexp"
	"sort"
	"strings"

	"github.com/nbd-wtf/go-nostr"
)

// ownerPattern matches the Space group identifier format:
//
//	{slug}-{16-hex-pubkey-prefix}-{8-hex-random}
//
// The captured group is the 16-character hex prefix of the owner's pubkey.
// Groups created before this scheme have no pubkey in their d-tag and will
// not match; those are allowed through (see RejectExternalMetadata).
var ownerPattern = regexp.MustCompile(`^[a-z0-9-]+-([0-9a-f]{16})-[0-9a-f]{8}$`)

// EventQuerier is the subset of eventstore.Store needed by the ownership
// resolver. Accepting this interface instead of the full store keeps the
// groups package decoupled from PostgreSQL.
type EventQuerier interface {
	QueryEvents(context.Context, nostr.Filter) (chan *nostr.Event, error)
}

// hexPubkey is what a hand-over must name. Older versions of Space published
// what was typed, an npub included.
var hexPubkey = regexp.MustCompile(`^[0-9a-f]{64}$`)

// maxTransferDepth bounds the transfer chain walk. Matches the Space client's
// MAX_TRANSFER_DEPTH (ownership.ts). A real chain will never approach this;
// the limit exists to cap adversarial event crafting.
const maxTransferDepth = 20

// memberWritePermissions are the admin-list permissions that grant a delegated
// admin the right to publish kind 39002 (member list) events.
var memberWritePermissions = map[string]bool{
	"add-user":    true,
	"remove-user": true,
}

// ResolveOwner determines the current owner of a group by:
//  1. Extracting the 16-hex pubkey prefix from the d-tag (Space identifier format).
//  2. Querying the store for kind 39000 events on that d-tag.
//  3. Walking the transfer chain: each owner's latest 39000 may carry a
//     ["transfer-to", successorPubkey] tag, which moves ownership forward.
//     See walkTransferChain.
//
// For new-format d-tags ({slug}-{16-hex-prefix}-{8-hex-random}), the genesis
// owner is identified by prefix match. For legacy d-tags (no embedded prefix),
// the genesis owner is the author of the earliest kind 39000 event in the store.
//
// Returns ("", nil) only when no ownership can be determined: legacy d-tags
// with no kind 39000 events in the store.
// Returns the resolved owner pubkey on success.
func ResolveOwner(ctx context.Context, q EventQuerier, dTag string) (string, error) {
	owner, _, err := resolveOwnerSince(ctx, q, dTag)
	return owner, err
}

// resolveOwnerSince is ResolveOwner, and the created_at of the hand-over that
// last made them the owner: notTransferred for one who never got it from anybody.
func resolveOwnerSince(ctx context.Context, q EventQuerier, dTag string) (string, nostr.Timestamp, error) {
	match := ownerPattern.FindStringSubmatch(dTag)

	// Fetch all kind 39000 events for this d-tag.
	events, err := queryGroupEvents(ctx, q, KindGroupMetadata, dTag)
	if err != nil {
		return "", notTransferred, err
	}

	if match != nil {
		// New-format d-tag: genesis owner prefix is embedded.
		prefix := match[1]

		// Find the genesis owner: the pubkey whose first 16 hex chars match
		// the prefix embedded in the d-tag.
		currentOwner := ""
		for _, evt := range events {
			if len(evt.PubKey) >= 16 && evt.PubKey[:16] == prefix {
				currentOwner = evt.PubKey
				break
			}
		}
		if currentOwner == "" {
			// No event from the genesis owner exists yet. The d-tag embeds a
			// prefix, so the only pubkey that can legitimately publish is one
			// matching that prefix (the genesis case, before any 39000 is stored).
			// Return the prefix as a partial match signal: callers compare it
			// against the event author's prefix.
			return "prefix:" + prefix, notTransferred, nil
		}

		owner, since := walkTransferChain(events, currentOwner)
		return owner, since, nil
	}

	// Legacy d-tag: no embedded pubkey prefix. Derive the genesis owner from
	// the earliest kind 39000 event in the store.
	if len(events) == 0 {
		return "", notTransferred, nil // no ownership data available
	}

	genesis := earliestEvent(events)
	owner, since := walkTransferChain(events, genesis.PubKey)
	return owner, since, nil
}

// notTransferred is before every created_at.
const notTransferred nostr.Timestamp = -1

// walkTransferChain follows transfer-to tags from the creator, returning the
// current owner and when they became it.
//
// Each step is the latest event of whoever owns the group at that point, and
// only if it is dated after they came to own it. So a group can be handed back,
// or twice to the same person, without an old step being followed again. Every
// step is later than the last, which makes a cycle impossible. The same rule as
// walkOwnership in Space's ownership.ts.
func walkTransferChain(events []*nostr.Event, creator string) (owner string, since nostr.Timestamp) {
	owner, since = creator, notTransferred
	for depth := 0; depth < maxTransferDepth; depth++ {
		latest := latestEventFrom(events, owner, since)
		if latest == nil {
			break
		}
		successor := getTagValue(latest, "transfer-to")
		// What names no key, or themselves, leaves the group with its owner.
		if successor == owner || !hexPubkey.MatchString(successor) {
			break
		}
		owner, since = successor, latest.CreatedAt
	}
	// One 39000 is kept per person. Once an owner who got the group back edits
	// it, their own hand-over is gone and the walk ends with them at once. The
	// hand-over back is still there, and says since when.
	for _, evt := range events {
		if evt.PubKey != owner && evt.CreatedAt > since && getTagValue(evt, "transfer-to") == owner {
			since = evt.CreatedAt
		}
	}
	return owner, since
}

// IsHandOver says whether evt hands a group to somebody else. Whoever deletes
// the one they signed would be the owner again, so it is kept.
func IsHandOver(evt *nostr.Event) bool {
	successor := getTagValue(evt, "transfer-to")
	return evt.Kind == KindGroupMetadata && successor != evt.PubKey && hexPubkey.MatchString(successor)
}

// KeepHandOver is khatru's OverwriteDeletionOutcome, for a relay without
// storage.WireDeletion. The hook takes the place of khatru's own check that the
// author asks, so it has to make that too.
func KeepHandOver(_ context.Context, target, deletion *nostr.Event) (accept bool, msg string) {
	if target.PubKey != deletion.PubKey {
		return false, "you are not the author of this event"
	}
	if IsHandOver(target) {
		return false, "a group that was handed over stays so"
	}
	return true, ""
}

// earliestEvent returns the event with the lowest created_at timestamp.
// On ties, the lowest event ID wins (deterministic).
func earliestEvent(events []*nostr.Event) *nostr.Event {
	if len(events) == 0 {
		return nil
	}
	earliest := events[0]
	for _, evt := range events[1:] {
		if evt.CreatedAt < earliest.CreatedAt {
			earliest = evt
		} else if evt.CreatedAt == earliest.CreatedAt && evt.ID < earliest.ID {
			earliest = evt
		}
	}
	return earliest
}

// IsAuthorizedMetadataWriter checks whether pubkey is allowed to publish
// the given metadata kind for the group identified by dTag.
//
// Rules (matching Space's trustedWriters.ts):
//   - 39000 (group metadata), 39001 (admin list): current owner only.
//   - 39002 (member list): current owner, or a delegated admin whose
//     add-user or remove-user permission appears in the latest 39001 the owner
//     signed since they became the owner.
//   - 39003-39009: current owner only (conservative default).
func IsAuthorizedMetadataWriter(ctx context.Context, q EventQuerier, dTag string, kind int, pubkey string) (bool, error) {
	owner, since, err := resolveOwnerSince(ctx, q, dTag)
	if err != nil {
		return false, err
	}

	// No owner resolved. For legacy d-tags this means no kind 39000 events
	// exist in the store, so there is no ownership to verify against. Reject:
	// new groups should use the new d-tag format, and existing legacy groups
	// already have 39000 events that establish ownership.
	if owner == "" {
		return false, nil
	}

	// Genesis case: no 39000 in the store yet, but the d-tag embeds the
	// creator's prefix. Match on prefix alone.
	if strings.HasPrefix(owner, "prefix:") {
		prefix := owner[7:]
		return len(pubkey) >= 16 && pubkey[:16] == prefix, nil
	}

	// Direct owner match covers all metadata kinds.
	if pubkey == owner {
		return true, nil
	}

	// For kind 39002, check delegated admin permissions.
	if kind == KindGroupMembers {
		return isDelegatedMemberWriter(ctx, q, dTag, pubkey, owner, since)
	}

	return false, nil
}

// StillCounts says whether a list of the group dTag that pubkey signed counts only
// because nobody has signed one since the group was handed over, going by all its
// details and lists. It has to stay then: without the newest an older one would
// count again. Once the new owner has signed either list, those from before count
// for nothing (see listsHandedOver), and who signed one may delete it, as may
// anybody in a group that was never handed over or is gone.
//
// signed is what was noted in SignedTable for the group, NotSigned if nothing.
func StillCounts(ctx context.Context, all []*nostr.Event, dTag string, kind int, pubkey string, signed nostr.Timestamp) (bool, error) {
	recs := records(all)
	owner, since, err := resolveOwnerSince(ctx, recs, dTag)
	if err != nil || since == notTransferred || signed == since {
		return false, err
	}
	if latestEventFrom(recs.ofKind(KindGroupAdmins), owner, since) != nil || latestEventFrom(recs.ofKind(KindGroupMembers), owner, since) != nil {
		return false, nil
	}
	may, err := IsAuthorizedMetadataWriter(ctx, recs, dTag, kind, pubkey)
	return !may, err
}

// SignedTable creates the table that notes for a group when the owner got it who has
// signed a list since. The lists from before count for nothing from then on, for
// good: also when the new owner deletes theirs again, which they may. Then nobody
// but the owner is in the group until they sign anew.
const SignedTable = `CREATE TABLE IF NOT EXISTS group_lists_signed (id text PRIMARY KEY, since bigint NOT NULL)`

// NotSigned stands for a group of which nothing is noted in SignedTable.
const NotSigned nostr.Timestamp = -2

// SignedSince says whether list is signed by an owner who got the group from
// somebody, and when they did, which is to be noted in SignedTable.
func SignedSince(ctx context.Context, all []*nostr.Event, list *nostr.Event) (since nostr.Timestamp, yes bool, err error) {
	owner, since, err := resolveOwnerSince(ctx, records(all), list.Tags.GetD())
	return since, err == nil && since != notTransferred && owner == list.PubKey && list.CreatedAt > since, err
}

// isDelegatedMemberWriter checks whether pubkey has add-user or remove-user
// permission in the latest kind 39001 the owner signed for this group after
// since. One from an earlier time as the owner does not count: whoever had the
// group in between may have removed that admin.
func isDelegatedMemberWriter(ctx context.Context, q EventQuerier, dTag string, pubkey string, owner string, since nostr.Timestamp) (bool, error) {
	events, err := queryGroupEvents(ctx, q, KindGroupAdmins, dTag)
	if err != nil {
		return false, err
	}

	return mayWriteMembers(latestEventFrom(events, owner, since), pubkey), nil
}

// mayWriteMembers says whether the admin list adminEvent lets pubkey change the
// member list.
func mayWriteMembers(adminEvent *nostr.Event, pubkey string) bool {
	if adminEvent == nil {
		return false // no admin list from the owner
	}

	// Parse the admin list. Two tag formats exist in the wild:
	//   NIP-29 spec: ["p", pubkey, role, permission1, permission2, ...]
	//   Space:       ["p", pubkey, permission1, permission2, ...]
	// Space's buildAdminTags (permissions.ts:172) omits the role label,
	// so permissions start at index 2. The scan below covers both formats
	// by checking every element from index 2 onward.
	for _, tag := range adminEvent.Tags {
		if len(tag) < 2 || tag[0] != "p" {
			continue
		}
		if tag[1] != pubkey {
			continue
		}
		for i := 2; i < len(tag); i++ {
			if memberWritePermissions[tag[i]] {
				return true
			}
		}
	}

	return false
}

// queryGroupEvents fetches all events of the given kind for a d-tag.
func queryGroupEvents(ctx context.Context, q EventQuerier, kind int, dTag string) ([]*nostr.Event, error) {
	filter := nostr.Filter{
		Kinds: []int{kind},
		Tags:  nostr.TagMap{"d": []string{dTag}},
		Limit: 100, // groups won't have more than this
	}
	ch, err := q.QueryEvents(ctx, filter)
	if err != nil {
		return nil, err
	}
	var events []*nostr.Event
	for evt := range ch {
		// An event stored under a second d tag is about another group.
		if evt.Tags.GetD() == dTag {
			events = append(events, evt)
		}
	}
	return events, nil
}

// latestEventFrom returns the most recent event signed by pubkey and dated later
// than after, using created_at descending and event ID as a deterministic tiebreak (matching
// Space's ownership.ts).
func latestEventFrom(events []*nostr.Event, pubkey string, after nostr.Timestamp) *nostr.Event {
	var candidates []*nostr.Event
	for _, evt := range events {
		if evt.PubKey == pubkey && evt.CreatedAt > after {
			candidates = append(candidates, evt)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].CreatedAt != candidates[j].CreatedAt {
			return candidates[i].CreatedAt > candidates[j].CreatedAt
		}
		return candidates[i].ID > candidates[j].ID
	})
	return candidates[0]
}

func countTags(event *nostr.Event, tagName string) int {
	n := 0
	for _, tag := range event.Tags {
		if len(tag) > 0 && tag[0] == tagName {
			n++
		}
	}
	return n
}

// getTagValue returns the value of the first tag with the given name,
// or "" if not found.
func getTagValue(event *nostr.Event, tagName string) string {
	for _, tag := range event.Tags {
		if len(tag) >= 2 && tag[0] == tagName {
			return tag[1]
		}
	}
	return ""
}
