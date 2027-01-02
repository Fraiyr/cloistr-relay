package readturns

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type key struct{}

type client struct{ address, connection string }

func as(address, connection string) context.Context {
	return context.WithValue(context.Background(), key{}, client{address, connection})
}

func turns(most int, wait time.Duration) *Turns {
	return &Turns{Most: most, Wait: wait, Client: func(ctx context.Context) (string, any) {
		c := ctx.Value(key{}).(client)
		return c.address, c.connection
	}}
}

func take(t *testing.T, turns *Turns, ctx context.Context) func() {
	t.Helper()
	done, err := turns.Take(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return done
}

func waitFor(t *testing.T, turns *Turns, n int) {
	t.Helper()
	for range 500 {
		if turns.Waiting() == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%d wait, want %d", turns.Waiting(), n)
}

// One connection asks a lot; another behind the same address is next all the same.
func TestTheNextTurnGoesToWhoHasFewest(t *testing.T) {
	l := turns(2, time.Minute)
	first, second := take(t, l, as("a", "greedy")), take(t, l, as("a", "greedy"))
	order := make(chan string, 5)
	ask := func(connection string, n int) {
		go func() {
			done, err := l.Take(as("a", connection))
			if err != nil {
				t.Error(err)
				return
			}
			order <- connection
			time.Sleep(5 * time.Millisecond)
			done()
		}()
		waitFor(t, l, n)
	}
	ask("greedy", 1)
	ask("greedy", 2)
	ask("other", 3)
	// Another address, and one without a limit, do not wait.
	take(t, l, as("b", "x"))()
	for range 9 {
		take(t, l, as("", "x"))
	}
	first()
	if got := <-order; got != "other" {
		t.Errorf("the first turn went to %s", got)
	}
	second()
	for range 2 {
		if got := <-order; got != "greedy" {
			t.Errorf("then %s", got)
		}
	}
	waitFor(t, l, 0)
}

func TestWaitingHasAnEnd(t *testing.T) {
	l := turns(1, 30*time.Millisecond)
	done := take(t, l, as("a", "x"))
	if _, err := l.Take(as("a", "y")); !errors.Is(err, ErrBusy) {
		t.Errorf("after the wait: %v", err)
	}
	ctx, cancel := context.WithCancel(as("a", "y"))
	cancel()
	if _, err := l.Take(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("the client went: %v", err)
	}
	if l.Waiting() != 0 {
		t.Errorf("%d still wait", l.Waiting())
	}
	done()
	done() // once more does no harm
	take(t, l, as("a", "y"))()
	if len(l.of) != 0 {
		t.Errorf("%d addresses are remembered with nothing running", len(l.of))
	}
}

// Never more than the limit at once, whatever comes together, and none is lost.
func TestNeverMoreThanTheLimit(t *testing.T) {
	l := turns(3, time.Millisecond)
	var running, most, ran atomic.Int32
	var all sync.WaitGroup
	for i := range 400 {
		all.Add(1)
		go func() {
			defer all.Done()
			ctx, cancel := context.WithTimeout(as("a", string(rune('a'+i%7))), time.Duration(1+i%5)*time.Millisecond)
			defer cancel()
			done, err := l.Take(ctx)
			if err != nil {
				return
			}
			now := running.Add(1)
			for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
			}
			ran.Add(1)
			time.Sleep(50 * time.Microsecond)
			running.Add(-1)
			done()
		}()
	}
	all.Wait()
	if most.Load() > 3 || ran.Load() < 3 {
		t.Errorf("%d ran at once, %d in all", most.Load(), ran.Load())
	}
	if len(l.of) != 0 || l.Waiting() != 0 {
		t.Errorf("left over: %d addresses, %d waiting", len(l.of), l.Waiting())
	}
}
