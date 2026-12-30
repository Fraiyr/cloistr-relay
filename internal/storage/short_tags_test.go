package storage_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

// A tag may lack its value, or be empty. Such an event gets an answer like any
// other, and the relay serves the next one.
func TestShortTags(t *testing.T) {
	short := []nostr.Tags{{{}}, {nil}, {{""}}, {{"d"}}, {{"d"}, {"d", "x"}}, {{}, {"d", "y"}}}
	for _, name := range []string{"e", "a", "p", "expiration", "h", "k", "q", "t", "-", "nonce", "relay", "challenge", "status", "delegation"} {
		short = append(short, nostr.Tags{{name}}, nostr.Tags{{"d", name}, {name}, {name, ""}})
	}
	for _, budget := range []time.Duration{0, 5 * time.Second} {
		w := newWritePath(t, budget)
		at := int64(1000)
		for _, kind := range []int{0, 1, 3, 5, 7, 1059, 9000, 10002, 20001, 30078, 39000} {
			for _, tags := range short {
				at++
				w.publish(w.event(kind, at, tags)) // fails the test without an answer
			}
		}
		last := w.event(1, at+1, nil)
		w.mustPublish(last)
		if got := w.stored(1); len(got) == 0 || got[0] != last.ID {
			t.Error("the relay no longer stores events")
		}
	}
}

// A d tag without a value is accepted like an empty one or none.
func TestShortDTagIsAccepted(t *testing.T) {
	w := newWritePath(t, 0)
	for i, tags := range []nostr.Tags{{{"d", ""}}, {{"d"}}, nil} {
		w.mustPublish(w.event(30078, int64(1000+i), tags))
	}
}

func faultyCheck(_ context.Context, evt *nostr.Event) (bool, string) {
	if evt.Tags.FindWithValue("t", "faulty") != nil {
		panic("test")
	}
	return false, ""
}

// A fault in a check, wherever it runs, ends the connection it came on and no
// other.
func TestAFaultStaysWithItsConnection(t *testing.T) {
	for _, budget := range []time.Duration{0, 5 * time.Second} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			w := newWritePath(t, budget, faultyCheck)
			other := w.dialAgain()
			if err := w.conn.WriteJSON([]any{"EVENT", w.event(1, 1000, nostr.Tags{{"t", "faulty"}})}); err != nil {
				t.Fatal(err)
			}
			_ = w.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, data, err := w.conn.ReadMessage(); err == nil || strings.Contains(err.Error(), "timeout") {
				t.Errorf("the connection stayed open: %s %v", data, err)
			}
			other.mustPublish(other.event(1, 1001, nil))
		})
	}
}
