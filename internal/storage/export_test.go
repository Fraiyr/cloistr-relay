package storage

import (
	"context"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

// FirstBatch is how many events the first batch for filter has.
func (r *Reader) FirstBatch(filter nostr.Filter) (int, error) {
	batch, _, err := r.readBatch(context.Background(), filter, nil, 1<<20)
	return len(batch), err
}

// SetReadOnTime sets readOnTime for the time of a test.
func SetReadOnTime(d time.Duration) (restore func()) {
	before := readOnTime
	readOnTime = d
	return func() { readOnTime = before }
}
