// Package readbudget limits the memory that stored events take between the
// database and the clients, over all connections of the process.
//
// Simply waiting at a limit would let slow clients, who hold that memory, stop
// everybody's reads. So from half the limit on, reads get along with little
// memory each, which leaves room for very many, and wait only at the limit.
package readbudget

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	most       = 128 << 20
	full       = 1 << 20  // for one read at a time, below half of most
	small      = 64 << 10 // the same, from there on
	waitAtMost = 15 * time.Second
)

// ErrBusy means that no memory came free in time.
var ErrBusy = errors.New("too many stored events are waiting for slow clients")

// Pod is the budget of this process.
var Pod = &Budget{most: most, wait: waitAtMost}

var waits = promauto.NewCounter(prometheus.CounterOpts{
	Name: "nostr_relay_read_memory_waits_total",
	Help: "Reads that had to wait because stored events in memory had reached their limit",
})

func init() {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "nostr_relay_read_memory_bytes",
		Help: "Stored events in memory on their way from the database to clients",
	}, func() float64 { return float64(Pod.Used()) })
}

// Budget is an amount of memory that reads share.
type Budget struct {
	most int
	wait time.Duration

	mu    sync.Mutex
	used  int
	freed chan struct{} // closed when some comes free; nil if nobody waits
}

// Share is what one read has of a Budget.
type Share struct {
	Limit int // bytes the read may bring into memory

	budget *Budget
	size   int
}

// Used returns how many bytes are taken.
func (b *Budget) Used() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// TakeNow returns a small share without waiting, for reads that nobody slow
// holds up.
func (b *Budget) TakeNow() *Share {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used += small
	return &Share{Limit: small, budget: b, size: small}
}

// Take returns a share, waiting for one if need be. The caller sets its real
// size once that is known, and releases it.
func (b *Budget) Take(ctx context.Context) (*Share, error) {
	var timeout <-chan time.Time
	for {
		b.mu.Lock()
		if b.used < b.most {
			limit := full
			if b.used >= b.most/2 {
				limit = small
			}
			b.used += limit
			b.mu.Unlock()
			return &Share{Limit: limit, budget: b, size: limit}, nil
		}
		if b.freed == nil {
			b.freed = make(chan struct{})
		}
		freed := b.freed
		b.mu.Unlock()
		if timeout == nil {
			waits.Inc()
			timer := time.NewTimer(b.wait)
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-freed:
		case <-timeout:
			return nil, ErrBusy
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Set changes the share to the size the read really has.
func (s *Share) Set(size int) {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used += size - s.size
	s.size = size
	if b.freed != nil && b.used < b.most {
		close(b.freed)
		b.freed = nil
	}
}

// Release gives the share back. Once more does no harm.
func (s *Share) Release() { s.Set(0) }
