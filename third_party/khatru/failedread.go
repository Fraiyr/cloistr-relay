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
	"fmt"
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

// maxReadName is NIP-01's limit for a subscription id, in characters.
const maxReadName = 64

// openRead is a REQ from its arrival until the client closes or replaces it, or
// it is refused or fails.
type openRead struct {
	id     string
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// tooMuch says why a REQ is refused before anything else is done with it, or "".
func (rl *Relay) tooMuch(ws *WebSocket, req *nostr.ReqEnvelope) string {
	if rl.MaxFilters > 0 && len(req.Filters) > rl.MaxFilters {
		return fmt.Sprintf("invalid: a REQ can have at most %d filters", rl.MaxFilters)
	}
	rl.clientsMutex.RLock()
	defer rl.clientsMutex.RUnlock()
	if _, replaces := ws.reads[req.SubscriptionID]; !replaces && rl.MaxReads > 0 && len(ws.reads) >= rl.MaxReads {
		return fmt.Sprintf("rate-limited: at most %d subscriptions can be open on one connection; close some first", rl.MaxReads)
	}
	return ""
}

type lookupKey struct{}

// IsLookup says that a query is the relay's own, made while it saves an event.
func IsLookup(ctx context.Context) bool { return ctx.Value(lookupKey{}) != nil }

type hidingKey struct{}

// WithHiding lets the store ask Hidden while it reads for the client of ctx.
func (rl *Relay) WithHiding(ctx context.Context) context.Context {
	if len(rl.HideEvent) == 0 {
		return ctx
	}
	return context.WithValue(ctx, hidingKey{}, rl)
}

// Hidden says whether the client that ctx reads for must not get evt. A store
// leaves those out before it applies a limit: an answer shorter than its limit
// would otherwise tell that something was left out, and when.
func Hidden(ctx context.Context, evt *nostr.Event) bool {
	rl, ok := ctx.Value(hidingKey{}).(*Relay)
	return ok && rl.hidden(ctx, evt)
}

func (rl *Relay) hidden(ctx context.Context, evt *nostr.Event) bool {
	for _, hide := range rl.HideEvent {
		if hide(ctx, evt) {
			return true
		}
	}
	return false
}

// runRead waits for the client's turn to read from the store: a connection has
// at most MaxRunningReads at once, each from its query until all it found is
// queued for the client. The caller calls done then. False: ctx ended first.
func (ws *WebSocket) runRead(ctx context.Context) (done func(), ok bool) {
	select {
	case ws.reading <- struct{}{}:
		return func() { <-ws.reading }, true
	case <-ctx.Done():
		return nil, false
	}
}

// startRead opens the REQ named id. NIP-01: it replaces an open one of that name.
func (rl *Relay) startRead(ctx context.Context, ws *WebSocket, id string) *openRead {
	rl.endRead(ws, id)
	read := &openRead{id: id}
	read.ctx, read.cancel = context.WithCancelCause(watchRead(ctx))
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	ws.reads[id] = read
	return read
}

// endRead stops the REQ named id for the client, also if it has no listener yet.
func (rl *Relay) endRead(ws *WebSocket, id string) {
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	if read, ok := ws.reads[id]; ok {
		rl.removeReadLocked(ws, read, ErrSubscriptionClosedByClient)
	}
}

// dropRead stops a REQ that was refused or failed. False if the client was
// first: then the name may be another REQ's by now, and nothing may be said
// under it.
func (rl *Relay) dropRead(ws *WebSocket, read *openRead) bool {
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	if ws.reads[read.id] != read || read.ctx.Err() != nil {
		return false
	}
	rl.removeReadLocked(ws, read, errors.New("refused or failed"))
	return true
}

// removeReadLocked removes a read that ws.reads holds. Every listener of its
// name is its own: a read replaced by another took its listeners with it.
func (rl *Relay) removeReadLocked(ws *WebSocket, read *openRead, cause error) {
	delete(ws.reads, read.id)
	read.cancel(cause)
	rl.removeListenerIdLocked(ws, read.id)
}

// addReadListener sends the REQ new events that match filter, unless the REQ
// has ended: its listeners are gone, and nothing would remove this one.
func (rl *Relay) addReadListener(ws *WebSocket, read *openRead, subrelay *Relay, filter nostr.Filter) {
	rl.clientsMutex.Lock()
	defer rl.clientsMutex.Unlock()
	if read.ctx.Err() == nil {
		rl.addListenerLocked(ws, read.id, subrelay, filter, read.cancel)
	}
}

// finishRequest ends the stored events of a REQ: EOSE only if all were read,
// and nothing if the client cancelled it. It may have opened a new one under the
// same name, and an answer now would look like that one's.
func (rl *Relay) finishRequest(ws *WebSocket, read *openRead) {
	err := readFailure(read.ctx)
	if err == nil {
		if read.ctx.Err() == nil {
			ws.WriteJSON(nostr.EOSEEnvelope(read.id))
		}
		return
	}
	if rl.dropRead(ws, read) {
		ws.WriteJSON(nostr.ClosedEnvelope{SubscriptionID: read.id, Reason: rl.readErrorReason(read.ctx, err)})
	}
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
