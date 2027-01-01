package middleware

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/logging"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/tracing"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/clientip"
)

// rejectPrivate asks handlers about a private event and leaves no trace of it,
// unless it is refused, and then no name. Every gift wrap is refused at first,
// until its one-time key has signed in; that is no news either.
func rejectPrivate(ctx context.Context, logger *logging.Logger, handlers []func(context.Context, *nostr.Event) (bool, string), event *nostr.Event) (bool, string) {
	for _, handler := range handlers {
		if reject, msg := handler(ctx, event); reject {
			if !strings.HasPrefix(msg, "auth-required") {
				logger.Info(ctx, "event rejected", map[string]interface{}{"kind": event.Kind, "reason": msg})
			}
			return reject, msg
		}
	}
	return false, ""
}

// RegisterObservability registers logging and tracing hooks with the relay
func RegisterObservability(relay *khatru.Relay) {
	logger := logging.Default().WithComponent("relay")

	// Connections are counted (internal/metrics) and not logged. When somebody
	// connects is when they send something, see logging.IsGiftWrap. Only one that
	// is refused is logged, below, with its address shortened.

	// Event processing observability
	originalRejectEvent := relay.RejectEvent
	relay.RejectEvent = nil

	relay.RejectEvent = append(relay.RejectEvent, func(ctx context.Context, event *nostr.Event) (bool, string) {
		if logging.IsPrivate(event) {
			return rejectPrivate(ctx, logger, originalRejectEvent, event)
		}

		ctx, span := tracing.StartSpan(ctx, "event.process")
		defer span.End()

		span.SetAttribute("event.id", logging.EventID(event))
		span.SetAttribute("event.kind", event.Kind)
		span.SetAttribute("event.pubkey", logging.EventKey(event))

		start := time.Now()

		// Run original handlers
		for _, handler := range originalRejectEvent {
			if reject, msg := handler(ctx, event); reject {
				span.SetStatus("rejected")
				span.SetAttribute("reject.reason", msg)

				logger.Info(ctx, "event rejected", map[string]interface{}{
					"event_id":    logging.EventID(event),
					"kind":        event.Kind,
					"reason":      msg,
					"duration_ms": float64(time.Since(start).Microseconds()) / 1000.0,
				})

				return reject, msg
			}
		}

		return false, ""
	})

	// Event saved logging
	relay.OnEventSaved = append(relay.OnEventSaved, func(ctx context.Context, event *nostr.Event) {
		if logging.IsPrivate(event) {
			return
		}
		logger.Debug(ctx, "event saved", map[string]interface{}{
			"event_id": logging.EventID(event),
			"kind":     event.Kind,
			"pubkey":   logging.EventKey(event),
		})
	})

	// Query observability
	originalRejectFilter := relay.RejectFilter
	relay.RejectFilter = nil

	relay.RejectFilter = append(relay.RejectFilter, func(ctx context.Context, filter nostr.Filter) (bool, string) {
		ctx, span := tracing.StartSpan(ctx, "filter.process")
		defer span.End()

		span.SetAttribute("filter.kinds", filter.Kinds)
		span.SetAttribute("filter.authors_count", len(filter.Authors))
		span.SetAttribute("filter.limit", filter.Limit)

		start := time.Now()

		// Run original handlers
		for _, handler := range originalRejectFilter {
			if reject, msg := handler(ctx, filter); reject {
				span.SetStatus("rejected")
				span.SetAttribute("reject.reason", msg)

				logger.Info(ctx, "filter rejected", map[string]interface{}{
					"kinds":       filter.Kinds,
					"reason":      msg,
					"duration_ms": float64(time.Since(start).Microseconds()) / 1000.0,
				})

				return reject, msg
			}
		}

		return false, ""
	})

	// Auth observability
	originalRejectConnection := relay.RejectConnection
	relay.RejectConnection = nil

	relay.RejectConnection = append(relay.RejectConnection, func(r *http.Request) bool {
		userAgent := r.Header.Get("User-Agent")

		for _, handler := range originalRejectConnection {
			if handler(r) {
				logger.Warn(context.Background(), "connection rejected", map[string]interface{}{
					"remote_ip":  clientip.Short(clientip.FromRequest(r)),
					"user_agent": userAgent,
				})
				return true
			}
		}

		return false
	})
}
