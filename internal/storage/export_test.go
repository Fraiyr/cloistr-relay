package storage

import (
	"context"

	"github.com/nbd-wtf/go-nostr"
)

// FirstBatch is how many events the first batch for filter has.
func (r *Reader) FirstBatch(filter nostr.Filter) (int, error) {
	batch, _, err := r.readBatch(context.Background(), filter, nil)
	return len(batch), err
}
