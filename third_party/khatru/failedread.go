package khatru

// Added by Cloistr; not in upstream khatru v0.19.1.
//
// Upstream answers a failed query with a NOTICE holding the raw error and then
// EOSE, and a failed or refused count with a NOTICE and then a count of 0. A
// client that reads before it replaces takes both for "nothing there" and
// overwrites what it could not see. Here every such read ends in CLOSED (or
// NEG-ERR), and the error itself stays with ReadErrorReason.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/nbd-wtf/go-nostr"
)

// CouldNotRead is what a client is told when ReadErrorReason is not set.
const CouldNotRead = "error: could not read, try again"

type readFailureKey struct{}

// watchRead returns a context that FailRead can report to.
func watchRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, readFailureKey{}, new(atomic.Pointer[error]))
}

// FailRead records that a read broke off after its query had started. The
// query calls it with the context it was given, before closing its channel.
// The first error counts.
func FailRead(ctx context.Context, err error) {
	if failure, ok := ctx.Value(readFailureKey{}).(*atomic.Pointer[error]); ok && err != nil {
		failure.CompareAndSwap(nil, &err)
	}
}

func readFailure(ctx context.Context) error {
	if failure, ok := ctx.Value(readFailureKey{}).(*atomic.Pointer[error]); ok {
		if err := failure.Load(); err != nil {
			return *err
		}
	}
	return nil
}

func (rl *Relay) readErrorReason(ctx context.Context, err error) string {
	if rl.ReadErrorReason != nil {
		return nostr.NormalizeOKMessage(rl.ReadErrorReason(ctx, err), "error")
	}
	rl.Log.Printf("read failed: %v\n", err)
	return CouldNotRead
}

// finishRequest ends the stored events of a REQ: EOSE only if all were read.
func (rl *Relay) finishRequest(ctx context.Context, ws *WebSocket, id string) {
	err := readFailure(ctx)
	if err == nil {
		ws.WriteJSON(nostr.EOSEEnvelope(id))
		return
	}
	if ctx.Err() != nil {
		return // the client closed the subscription or left, and that stopped the read
	}
	reason := rl.readErrorReason(ctx, err)
	rl.removeListenerId(ws, id)
	ws.WriteJSON(nostr.ClosedEnvelope{SubscriptionID: id, Reason: reason})
}

// closeCount answers a COUNT that has no number.
func closeCount(ctx context.Context, ws *WebSocket, id string, err error) {
	reason := err.Error()
	if strings.HasPrefix(reason, "auth-required:") {
		RequestAuth(ctx)
	}
	ws.WriteJSON(nostr.ClosedEnvelope{SubscriptionID: id, Reason: reason})
}

func (rl *Relay) rejectCount(ctx context.Context, filter nostr.Filter) error {
	for _, reject := range rl.RejectCountFilter {
		if rejecting, msg := reject(ctx, filter); rejecting {
			return errors.New(nostr.NormalizeOKMessage(msg, "blocked"))
		}
	}
	return nil
}
