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

// SetReadEnd sets the end of a read for the time of a test.
func SetReadEnd(d time.Duration, most int) (restore func()) {
	wasTime, wasMost := readTime, readMost
	readTime, readMost = d, most
	return func() { readTime, readMost = wasTime, wasMost }
}

// NewestOfKinds is the query for a filter that names only kinds and a time.
var NewestOfKinds = newestOfKinds
