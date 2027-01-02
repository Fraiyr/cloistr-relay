package relay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"strings"
	"unicode/utf8"

	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readturns"
)

// answerFailedReads decides what a client hears when a read fails: never EOSE
// or a count, and never the database's own words (see
// third_party/khatru/failedread.go).
func answerFailedReads(r *khatru.Relay) {
	r.ReadErrorReason = readErrorReason
	r.RejectFilter = append(r.RejectFilter, rejectUnstorableText)
	r.RejectCountFilter = append(r.RejectCountFilter, rejectUnstorableText)
}

// Filters the store refuses to run. Trying again would not help.
var refusedFilters = []error{
	postgresql.TooManyIDs, postgresql.TooManyAuthors, postgresql.TooManyKinds,
	postgresql.TooManyTagValues,
}

func readErrorReason(_ context.Context, err error) string {
	for _, refused := range refusedFilters {
		if errors.Is(err, refused) {
			return "invalid: " + refused.Error()
		}
	}
	if errors.Is(err, readturns.ErrBusy) { // counted there
		return "rate-limited: too many questions from your address at once; try again in a moment"
	}
	id := make([]byte, 4)
	_, _ = rand.Read(id)
	ref := hex.EncodeToString(id)
	log.Printf("read failed, ref %s: %v", ref, err)
	return khatru.CouldNotRead + " (ref " + ref + ")"
}

// rejectUnstorableText refuses text PostgreSQL cannot hold. No stored event
// has it, and as a query parameter it fails the whole query.
func rejectUnstorableText(_ context.Context, f nostr.Filter) (bool, string) {
	bad := func(values ...string) bool {
		for _, v := range values {
			if strings.ContainsRune(v, 0) || !utf8.ValidString(v) {
				return true
			}
		}
		return false
	}
	found := bad(f.Search) || bad(f.IDs...) || bad(f.Authors...)
	for key, values := range f.Tags {
		found = found || bad(key) || bad(values...)
	}
	if found {
		return true, "invalid: a filter cannot hold a NUL byte or broken UTF-8"
	}
	return false, ""
}
