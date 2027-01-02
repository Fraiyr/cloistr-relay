// Package named gives the messages between apps and signers (NIP-46) and wallets
// (NIP-47) only to those who name whom they are for.
//
// They are not stored: a subscription gets them as they come. Most signers and
// wallets do not sign in to a relay, so that cannot be asked. Every client asks by a
// key that it knows, though, and one that names nobody has no use for them.
package named

import (
	"context"
	"slices"
	"sync"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// kinds: a signer's requests and answers; a wallet's requests, answers and notices.
	kinds = []int{nostr.KindNostrConnect, 23194, 23195, 23196, 23197}
	// byWallet are those that a wallet signs.
	byWallet = []int{23195, 23196, 23197}
)

const (
	// maxInFilter is how many keys a filter may name. With more it names nobody in
	// particular. Amber asks in one filter for one key per app that is connected to
	// it.
	maxInFilter = 100
	// maxOpen is how many different keys the open subscriptions of one connection
	// may name together.
	maxOpen = 500

	unnamed = "restricted: name the recipient (#p), at most 100 keys in one filter"
	tooMany = "restricted: the open subscriptions of one connection can name at most 500 recipients; close some first"
)

var refused = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "nostr_relay_unnamed_reads_refused_total",
	Help: "Filters refused because they ask for messages of signers or wallets and name no recipient, or too many",
}, []string{"why"})

// Register makes r keep the rule, for its own events and for those that come from
// another pod. ours says whose connections may name any number of keys: a service of
// ours asks for many people over one.
//
// A filter that lists one of the kinds and names nobody is refused, and with it the
// whole question. One without kinds is answered without these messages: clients ask
// like that for everything else.
func Register(r *khatru.Relay, ours func(ctx context.Context) bool) {
	open := &counter{of: map[any]map[string]int{}}
	r.RejectFilter = append(r.RejectFilter, func(ctx context.Context, filter nostr.Filter) (bool, string) {
		if !slices.ContainsFunc(filter.Kinds, covered) {
			return false, ""
		}
		keys := named(filter)
		if keys == nil {
			refused.WithLabelValues("unnamed").Inc()
			return true, unnamed
		}
		if !ours(ctx) && !open.add(ctx, khatru.GetConnection(ctx), keys) {
			refused.WithLabelValues("too_many").Inc()
			return true, tooMany
		}
		return false, ""
	})
	r.PreventListener = append(r.PreventListener, func(filter nostr.Filter, evt *nostr.Event) bool {
		return covered(evt.Kind) && (len(filter.Kinds) == 0 || named(filter) == nil)
	})
}

func covered(kind int) bool { return slices.Contains(kinds, kind) }

// named returns the keys that filter names, nil if it names nobody: the recipients,
// or the senders if it also names the message that they answer, whose id only who
// sent it knows. A sender alone is not enough, for everybody knows a person's key; but
// a wallet's is not a person's, and some apps ask for what it says by that alone.
func named(filter nostr.Filter) []string {
	if keys := filter.Tags["p"]; whole(keys) {
		return keys
	}
	onlyWallets := !slices.ContainsFunc(filter.Kinds, func(kind int) bool { return covered(kind) && !slices.Contains(byWallet, kind) })
	if whole(filter.Authors) && (whole(filter.Tags["e"]) || onlyWallets) {
		return filter.Authors
	}
	return nil
}

func whole(keys []string) bool {
	return len(keys) > 0 && len(keys) <= maxInFilter && !slices.ContainsFunc(keys, func(key string) bool { return !nostr.IsValid32ByteHex(key) })
}

// counter counts the keys that each connection names in its open subscriptions.
type counter struct {
	mu sync.Mutex
	of map[any]map[string]int // connection, key: in how many filters
}

// add counts keys for connection until ctx ends, which is when the subscription is
// closed. False, and nothing is counted, if they would be too many.
func (c *counter) add(ctx context.Context, connection any, keys []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.of[connection]
	more := map[string]bool{}
	for _, key := range keys {
		if count[key] == 0 {
			more[key] = true
		}
	}
	if len(count)+len(more) > maxOpen {
		return false
	}
	if count == nil {
		count = map[string]int{}
		c.of[connection] = count
	}
	for _, key := range keys {
		count[key]++
	}
	context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, key := range keys {
			if count[key]--; count[key] == 0 {
				delete(count, key)
			}
		}
		if len(count) == 0 && len(c.of[connection]) == 0 {
			delete(c.of, connection)
		}
	})
	return true
}
