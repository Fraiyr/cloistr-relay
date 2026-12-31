// Package readbudget limits the memory that stored events take between the
// database and the clients, over all connections of the process.
//
// Simply waiting at a limit would let slow clients, who hold that memory, stop
// everybody's reads. So from half the limit on, reads get along with little
// memory each, which leaves room for very many, and wait only at the limit. The
// same goes for the part of it that one address may have.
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
	mostOfOne  = 16 << 20 // for one address
	full       = 1 << 20  // for one read at a time, below half of most
	small      = 64 << 10 // the same, from there on
	waitAtMost = 15 * time.Second
)

// ErrBusy means that no memory came free in time.
var ErrBusy = errors.New("too many stored events are waiting for slow clients")

// Pod is the budget of this process.
var Pod = &Budget{most: most, mostOfOne: mostOfOne, wait: waitAtMost}

var waits = promauto.NewCounter(prometheus.CounterOpts{
	Name: "nostr_relay_read_memory_waits_total",
	Help: "Reads that had to wait because stored events in memory, in all or for their address, had reached the limit",
})

func init() {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "nostr_relay_read_memory_bytes",
		Help: "Stored events in memory on their way from the database to clients",
	}, func() float64 { return float64(Pod.Used()) })
}

// Budget is an amount of memory that reads share.
type Budget struct {
	most      int
	mostOfOne int
	wait      time.Duration

	// Address names the client a read is for, "" if it stands for many. To be
	// set before the first read; without it there is no limit per address.
	Address func(context.Context) string

	mu    sync.Mutex
	used  int
	of    map[string]int // used, by address
	freed chan struct{}  // closed when some comes free; nil if nobody waits
}

// Share is what one read has of a Budget.
type Share struct {
	Limit int // bytes the read may bring into memory

	budget  *Budget
	address string
	size    int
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
	return b.share("", small)
}

// Take returns a share, waiting for one if need be. The caller sets its real
// size once that is known, and releases it.
func (b *Budget) Take(ctx context.Context) (*Share, error) {
	address := ""
	if b.Address != nil {
		address = b.Address(ctx)
	}
	var timeout <-chan time.Time
	for {
		b.mu.Lock()
		ofOne := 0
		if address != "" {
			ofOne = b.of[address]
		}
		if b.used < b.most && (address == "" || ofOne < b.mostOfOne) {
			limit := full
			if b.used >= b.most/2 || (address != "" && ofOne >= b.mostOfOne/2) {
				limit = small
			}
			s := b.share(address, limit)
			b.mu.Unlock()
			return s, nil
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

// share takes size for address. The caller holds mu.
func (b *Budget) share(address string, size int) *Share {
	s := &Share{Limit: size, budget: b, address: address}
	b.change(s, size)
	return s
}

func (b *Budget) change(s *Share, size int) {
	diff := size - s.size
	s.size = size
	b.used += diff
	if s.address != "" {
		if b.of == nil {
			b.of = map[string]int{}
		}
		if b.of[s.address] += diff; b.of[s.address] == 0 {
			delete(b.of, s.address)
		}
	}
	if diff < 0 && b.freed != nil { // whoever waits looks again
		close(b.freed)
		b.freed = nil
	}
}

// Set changes the share to the size the read really has.
func (s *Share) Set(size int) {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.change(s, size)
}

// Release gives the share back. Once more does no harm.
func (s *Share) Release() { s.Set(0) }
