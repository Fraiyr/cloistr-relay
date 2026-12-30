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

// startRead opens the REQ named id. NIP-01: it replaces an open one of that name.
func (rl *Relay) startRead(ctx context.Context, ws *WebSocket, id string) (context.Context, context.CancelCauseFunc) {
	rl.endRead(ws, id)
	ctx, cancel := context.WithCancelCause(watchRead(ctx))
	ws.reads[id] = cancel
	return ctx, cancel
}

// endRead stops the REQ named id, also one that has no listener yet.
func (rl *Relay) endRead(ws *WebSocket, id string) {
	if cancel, ok := ws.reads[id]; ok {
		cancel(ErrSubscriptionClosedByClient)
		delete(ws.reads, id)
	}
	rl.removeListenerId(ws, id)
}

// addListenerIfOpen is addListener, unless endRead came first: that has already
// removed the REQ's listeners and will not come back for this one.
func (rl *Relay) addListenerIfOpen(ctx context.Context, ws *WebSocket, id string, subrelay *Relay, filter nostr.Filter, cancel context.CancelCauseFunc) {
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	if ctx.Err() == nil {
		rl.addListenerLocked(ws, id, subrelay, filter, cancel)
	}
}

// finishRequest ends the stored events of a REQ: EOSE only if all were read,
// and nothing if the client cancelled it.
func (rl *Relay) finishRequest(ctx context.Context, ws *WebSocket, id string) {
	if ctx.Err() != nil {
		// The client closed the subscription or left. It may have opened a new one
		// under the same name, and an answer now would look like that one's.
		return
	}
	err := readFailure(ctx)
	if err == nil {
		ws.WriteJSON(nostr.EOSEEnvelope(id))
		return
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
