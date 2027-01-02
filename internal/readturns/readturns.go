// Package readturns limits how many queries for one address run in the database
// at the same time. The connections to it are few, and a handful of slow questions
// from one place would otherwise hold them all.
//
// A turn is only for the query itself, not for the time a client takes what was
// found: many people can be behind one address, a phone network's say, and a slow
// one among them must not keep the others waiting. Whoever is over the limit waits,
// and the next turn goes to the connection that has the fewest.
package readturns

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// ErrBusy means that no turn came in time.
var ErrBusy = errors.New("too many questions from one address are being answered")

// Pod is the limit of this process. It limits nothing until Most and Address are
// set, before the first query.
var Pod = &Turns{Wait: 15 * time.Second}

var (
	waits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "nostr_relay_read_turn_waits_total",
		Help: "Queries that had to wait because their address had too many running",
	})
	gaveUp = promauto.NewCounter(prometheus.CounterOpts{
		Name: "nostr_relay_read_turn_gave_up_total",
		Help: "Queries that were refused after waiting for a turn in vain",
	})
)

func init() {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "nostr_relay_read_turn_waiting",
		Help: "Queries waiting for a turn because their address has too many running",
	}, func() float64 { return float64(Pod.Waiting()) })
}

// Turns is a limit of queries per address.
type Turns struct {
	Most int           // at the same time for one address; 0: no limit
	Wait time.Duration // for a turn, at most

	// Client names the address and the connection that ctx is for. An address ""
	// has no limit: it stands for many, or for the relay itself.
	Client func(ctx context.Context) (address string, connection any)

	mu   sync.Mutex
	of   map[string]*line
	wait int
}

// line is what runs and waits for one address.
type line struct {
	running int
	by      map[any]int // running, by connection
	waiting []*waiter   // in the order they came
}

type waiter struct {
	connection any
	turn       chan struct{} // closed when it has it
}

// Waiting returns how many queries wait, for all addresses.
func (t *Turns) Waiting() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.wait
}

// Take waits for a turn. The caller calls done after the query.
func (t *Turns) Take(ctx context.Context) (done func(), err error) {
	if t.Most < 1 || t.Client == nil {
		return func() {}, nil
	}
	address, connection := t.Client(ctx)
	if address == "" {
		return func() {}, nil
	}
	var once sync.Once
	done = func() { once.Do(func() { t.release(address, connection) }) }

	t.mu.Lock()
	l := t.of[address]
	if l == nil {
		if t.of == nil {
			t.of = map[string]*line{}
		}
		l = &line{by: map[any]int{}}
		t.of[address] = l
	}
	if l.running < t.Most { // then nobody waits
		l.running++
		l.by[connection]++
		t.mu.Unlock()
		return done, nil
	}
	w := &waiter{connection, make(chan struct{})}
	l.waiting = append(l.waiting, w)
	t.wait++
	t.mu.Unlock()
	waits.Inc()

	timer := time.NewTimer(t.Wait)
	defer timer.Stop()
	select {
	case <-w.turn:
		return done, nil
	case <-timer.C:
		err = ErrBusy
	case <-ctx.Done():
		err = ctx.Err()
	}
	t.mu.Lock()
	for i := range l.waiting {
		if l.waiting[i] == w {
			l.waiting = append(l.waiting[:i], l.waiting[i+1:]...)
			t.wait--
			t.mu.Unlock()
			if err == ErrBusy {
				gaveUp.Inc()
			}
			return nil, err
		}
	}
	t.mu.Unlock()
	if err != ErrBusy { // the turn came in the same moment, and nobody wants it
		done()
		return nil, err
	}
	return done, nil
}

// release ends a turn and gives it to whom it is due.
func (t *Turns) release(address string, connection any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	l := t.of[address]
	l.running--
	if l.by[connection]--; l.by[connection] == 0 {
		delete(l.by, connection)
	}
	next := -1
	for i, w := range l.waiting {
		if next < 0 || l.by[w.connection] < l.by[l.waiting[next].connection] {
			next = i
		}
	}
	if next >= 0 {
		w := l.waiting[next]
		l.waiting = append(l.waiting[:next], l.waiting[next+1:]...)
		t.wait--
		l.running++
		l.by[w.connection]++
		close(w.turn)
	}
	if l.running == 0 {
		delete(t.of, address)
	}
}
