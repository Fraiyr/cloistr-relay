package khatru

import (
	"context"
	"errors"
	"sync"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip45/hyperloglog"
)

// handleRequest changes filter to what the client may see of it (Cloistr: for
// new events too, which upstream matches with the filter as the client sent it).
// It calls accepted before it queries, for the caller to listen for new events
// from then on: one saved while the query runs would otherwise reach nobody.
func (rl *Relay) handleRequest(ctx context.Context, id string, eose *sync.WaitGroup, ws *WebSocket, filter *nostr.Filter, accepted func()) error {
	defer eose.Done()

	// overwrite the filter (for example, to eliminate some kinds or
	// that we know we don't support)
	for _, ovw := range rl.OverwriteFilter {
		ovw(ctx, filter)
	}

	// then check if we'll reject this filter (we apply this after overwriting
	// because we may, for example, remove some things from the incoming filters
	// that we know we don't support, and then if the end result is an empty
	// filter we can just reject it)
	for _, reject := range rl.RejectFilter {
		if reject, msg := reject(ctx, *filter); reject {
			return errors.New(nostr.NormalizeOKMessage(msg, "blocked"))
		}
	}

	accepted()

	// Cloistr: after the checks, or "limit":0 would be a way around them.
	if filter.LimitZero {
		// don't do any queries, just subscribe to future events
		return nil
	}

	// run the functions to query events (generally just one,
	// but we might be fetching stuff from multiple places)
	eose.Add(len(rl.QueryEvents))
	for _, query := range rl.QueryEvents {
		done, ok := ws.runRead(ctx)
		if !ok {
			eose.Done()
			continue
		}
		ch, err := query(rl.WithHiding(ctx), *filter)
		if err != nil {
			FailRead(ctx, err)
			done()
			eose.Done()
			continue
		} else if ch == nil {
			done()
			eose.Done()
			continue
		}

		go func(ch chan *nostr.Event) {
			defer eose.Done()
			defer done()
			defer rl.closeOnFault(ws)
			for event := range ch {
				if rl.hidden(ctx, event) {
					continue
				}
				for _, ovw := range rl.OverwriteResponseEvent {
					ovw(ctx, event)
				}
				ws.WriteJSON(nostr.EventEnvelope{SubscriptionID: &id, Event: *event})
			}
		}(ch)
	}

	return nil
}

func (rl *Relay) handleCountRequest(ctx context.Context, filter nostr.Filter) (int64, error) {
	// check if we'll reject this filter
	if err := rl.rejectCount(ctx, filter); err != nil {
		return 0, err
	}

	// run the functions to count (generally it will be just one)
	var subtotal int64 = 0
	for _, count := range rl.CountEvents {
		res, err := count(ctx, filter)
		if err != nil {
			return 0, errors.New(rl.readErrorReason(ctx, err))
		}
		subtotal += res
	}

	return subtotal, nil
}

func (rl *Relay) handleCountRequestWithHLL(
	ctx context.Context,
	filter nostr.Filter,
	offset int,
) (int64, *hyperloglog.HyperLogLog, error) {
	// check if we'll reject this filter
	if err := rl.rejectCount(ctx, filter); err != nil {
		return 0, nil, err
	}

	// run the functions to count (generally it will be just one)
	var subtotal int64 = 0
	var hll *hyperloglog.HyperLogLog
	for _, countHLL := range rl.CountEventsHLL {
		res, fhll, err := countHLL(ctx, filter, offset)
		if err != nil {
			return 0, nil, errors.New(rl.readErrorReason(ctx, err))
		}
		subtotal += res
		if fhll != nil {
			if hll == nil {
				hll = fhll
			} else {
				hll.Merge(fhll)
			}
		}
	}

	return subtotal, hll, nil
}
