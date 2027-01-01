package khatru

import (
	"context"
	"errors"
	"fmt"

	"github.com/fiatjaf/eventstore"
	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip77/negentropy"
	"github.com/nbd-wtf/go-nostr/nip77/negentropy/storage/vector"
)

type NegentropySession struct {
	neg           *negentropy.Negentropy
	postponeClose func()
}

// EndSyncs ends all open NIP-77 sessions: they keep the ids they began with, also
// for a client that may no longer have them. The client has to begin again.
func (rl *Relay) EndSyncs() {
	rl.clientsMutex.RLock()
	defer rl.clientsMutex.RUnlock()
	for ws := range rl.clients {
		ws.negentropySessions.Clear()
	}
}

func (rl *Relay) startNegentropySession(ctx context.Context, filter nostr.Filter) (*vector.Vector, error) {
	ctx = watchRead(eventstore.SetNegentropy(ctx))

	// do the same overwrite/reject flow we do in normal REQs
	for _, ovw := range rl.OverwriteFilter {
		ovw(ctx, &filter)
	}
	if filter.LimitZero {
		return nil, fmt.Errorf("invalid limit 0")
	}
	for _, reject := range rl.RejectFilter {
		if reject, msg := reject(ctx, filter); reject {
			return nil, errors.New(nostr.NormalizeOKMessage(msg, "blocked"))
		}
	}

	// fetch events and add them to a negentropy Vector store
	vec := vector.New()
	for _, query := range rl.QueryEvents {
		ch, err := query(rl.WithHiding(ctx), filter)
		if err != nil {
			return nil, errors.New(rl.readErrorReason(ctx, err))
		} else if ch == nil {
			continue
		}

		for event := range ch {
			if rl.hidden(ctx, event) {
				continue
			}
			// since the goal here is to sync databases we won't do fancy stuff like overwrite events
			vec.Insert(event.CreatedAt, event.ID)
		}
	}
	if err := readFailure(ctx); err != nil {
		return nil, errors.New(rl.readErrorReason(ctx, err))
	}
	vec.Seal()

	return vec, nil
}
