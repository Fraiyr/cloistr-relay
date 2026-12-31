package khatru

// Added by Cloistr.

import (
	"context"
	"sync/atomic"
)

type noteKey struct{}

func withNote(ctx context.Context) (context.Context, *atomic.Pointer[string]) {
	note := new(atomic.Pointer[string])
	return context.WithValue(ctx, noteKey{}, note), note
}

// Note sets the text of the OK true that answers the event being handled. ctx
// is the one the hook was called with.
func Note(ctx context.Context, text string) {
	if note, ok := ctx.Value(noteKey{}).(*atomic.Pointer[string]); ok {
		note.Store(&text)
	}
}
