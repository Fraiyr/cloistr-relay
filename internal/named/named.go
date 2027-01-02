// Package named gives the messages between apps and signers (NIP-46) and wallets
// (NIP-47) only to those who name one of the two sides.
//
// They are not stored: a subscription gets them as they come. Most signers and
// wallets do not sign in to a relay, so that cannot be asked. Every client asks by a
// key that it knows, though, and one that names nobody has no use for them.
package named

import (
	"context"
	"slices"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// kinds: a signer's requests and answers; a wallet's requests, answers and notices.
var kinds = []int{nostr.KindNostrConnect, 23194, 23195, 23196, 23197}

// maxKeys is how many keys a filter may name. With more it names nobody in
// particular. Amber asks in one filter for one key per app that is connected to it.
const maxKeys = 100

const reason = "restricted: name the recipient (#p) or the sender (authors), at most 100 keys in one filter"

var refused = promauto.NewCounter(prometheus.CounterOpts{
	Name: "nostr_relay_unnamed_reads_refused_total",
	Help: "Filters refused because they ask for messages of signers or wallets and name neither side",
})

// Register makes r keep the rule, for its own events and for those that come from
// another pod.
//
// A filter that lists one of the kinds and names nobody is refused, and with it the
// whole question. One without kinds is answered without these messages: clients ask
// like that for everything else.
func Register(r *khatru.Relay) {
	r.RejectFilter = append(r.RejectFilter, func(_ context.Context, filter nostr.Filter) (bool, string) {
		if names(filter) || !slices.ContainsFunc(filter.Kinds, covered) {
			return false, ""
		}
		refused.Inc()
		return true, reason
	})
	r.PreventListener = append(r.PreventListener, func(filter nostr.Filter, evt *nostr.Event) bool {
		return covered(evt.Kind) && !names(filter)
	})
}

func covered(kind int) bool { return slices.Contains(kinds, kind) }

// names says whether filter names a recipient or a sender.
func names(filter nostr.Filter) bool {
	for _, keys := range [][]string{filter.Tags["p"], filter.Authors} {
		if len(keys) > 0 && len(keys) <= maxKeys && !slices.ContainsFunc(keys, func(key string) bool { return !nostr.IsValid32ByteHex(key) }) {
			return true
		}
	}
	return false
}
