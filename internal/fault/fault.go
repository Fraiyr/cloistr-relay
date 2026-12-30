// Package fault carries a fault out of a helper goroutine to the goroutine that
// waits for it, where it can be dealt with for one connection.
package fault

import (
	"log"
	"runtime/debug"
)

// Go runs fn in a goroutine. The channel receives nil when fn returns, or the
// value it faulted with; it is buffered, so nobody has to wait for it.
func Go(fn func()) <-chan any {
	done := make(chan any, 1)
	go func() {
		defer func() {
			value := recover()
			if value != nil {
				log.Printf("fault: %v\n%s", value, debug.Stack())
			}
			done <- value
		}()
		fn()
	}()
	return done
}

// Raise passes on what Go's channel gave.
func Raise(value any) {
	if value != nil {
		panic(value)
	}
}
