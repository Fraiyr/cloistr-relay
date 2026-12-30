// Package fault carries a fault out of a helper goroutine to the goroutine that
// waits for it, where it can be dealt with for one connection, and counts them.
package fault

import (
	"log"
	"runtime/debug"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Where a fault was caught. One raised from a helper is counted there and again
// for its connection.
const (
	Connection = "connection"
	Helper     = "helper"
	PubSub     = "pubsub"
)

var total = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "nostr_relay_faults_total",
	Help: "Faults caught while handling a message, by where they were caught. Each one is a bug.",
}, []string{"where"})

func init() {
	for _, where := range []string{Connection, Helper, PubSub} {
		total.WithLabelValues(where) // present at 0, so that the first one shows as an increase
	}
}

// Count records a fault that was caught at where.
func Count(where string) { total.WithLabelValues(where).Inc() }

// Contain runs fn and logs and counts a fault in it. It returns the value fn
// faulted with, or nil.
func Contain(where string, fn func()) (value any) {
	defer func() {
		if value = recover(); value != nil {
			Count(where)
			log.Printf("fault (%s): %v\n%s", where, value, debug.Stack())
		}
	}()
	fn()
	return nil
}

// Go runs fn in a goroutine. The channel receives nil when fn returns, or the
// value it faulted with; it is buffered, so nobody has to wait for it.
func Go(fn func()) <-chan any {
	done := make(chan any, 1)
	go func() { done <- Contain(Helper, fn) }()
	return done
}

// Raise passes on what Go's channel gave.
func Raise(value any) {
	if value != nil {
		panic(value)
	}
}
