package relay

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func answerTo(t *testing.T, c *websocket.Conn, message string) string {
	t.Helper()
	if err := c.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, answer, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("%.60s: %v", message, err)
	}
	return strings.TrimSpace(string(answer))
}

// A live event never waits for a client, however long a write may take.
func TestBroadcastNeverWaits(t *testing.T) {
	dropped := make(chan string, 10)
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.WriteWait = time.Hour
		rl.OnClientDropped = func(why string) { dropped <- why }
	})
	slowReader(t, rl, dial())
	evt := &nostr.Event{Kind: 1, Content: strings.Repeat("x", 100_000), Tags: nostr.Tags{}}
	start := time.Now()
	for range 1500 { // more than waits for one client, so it is closed
		rl.BroadcastEvent(evt)
	}
	// Waiting would take the hour above. A busy CI machine took 3 s without it.
	if took := time.Since(start); took > 30*time.Second {
		t.Errorf("took %v", took)
	}
	waitForListeners(t, rl, 0)
	wantDropped(t, dropped, khatru.DroppedBehind)
}

// wantDropped checks that one client was dropped, for the reason why.
func wantDropped(t *testing.T, dropped chan string, why string) {
	t.Helper()
	select {
	case got := <-dropped:
		if got != why {
			t.Errorf("dropped for %q, want %q", got, why)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("nobody was dropped, want %q", why)
	}
	select {
	case got := <-dropped:
		t.Errorf("dropped again, for %q", got)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestATimedOutWriteIsReported(t *testing.T) {
	dropped := make(chan string, 10)
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.OnClientDropped = func(why string) { dropped <- why }
	})
	slowReader(t, rl, dial())
	for range 60 { // fewer than may wait, but more than the buffers hold
		rl.BroadcastEvent(&nostr.Event{Kind: 1, Content: strings.Repeat("x", 100_000), Tags: nostr.Tags{}})
	}
	wantDropped(t, dropped, khatru.DroppedTimeout)
}

func TestAClientThatLeavesIsNotDropped(t *testing.T) {
	dropped := make(chan string, 10)
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.OnClientDropped = func(why string) { dropped <- why }
	})
	c := dial()
	if got := answerTo(t, c, `["REQ","s",{"kinds":[1]}]`); got != `["EOSE","s"]` {
		t.Fatal(got)
	}
	_ = c.Close()
	waitForListeners(t, rl, 0)
	rl.BroadcastEvent(&nostr.Event{Kind: 1, Tags: nostr.Tags{}})
	select {
	case why := <-dropped:
		t.Errorf("counted as dropped: %s", why)
	case <-time.After(200 * time.Millisecond):
	}
}

// A slow client that reads gets everything it asked for, in order, though it is
// many times what waits for it at once.
func TestALongAnswerArrivesWhole(t *testing.T) {
	const stored = 300
	query := func(context.Context, nostr.Filter) (chan *nostr.Event, error) {
		ch := make(chan *nostr.Event)
		go func() {
			defer close(ch)
			for i := range stored {
				ch <- &nostr.Event{Kind: 1, CreatedAt: nostr.Timestamp(i), Content: strings.Repeat("x", 1_000), Tags: nostr.Tags{}}
			}
		}()
		return ch, nil
	}
	_, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.WriteWait = 5 * time.Second // as in production; this client is slow, not stuck
		rl.QueryEvents = append(rl.QueryEvents, query)
	})
	c := dial()
	if err := c.WriteMessage(websocket.TextMessage, []byte(`["REQ","s",{"kinds":[1]}]`)); err != nil {
		t.Fatal(err)
	}
	for i := range stored + 1 {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, message, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		want := fmt.Sprintf(`"created_at":%d,`, i)
		if i == stored {
			want = `["EOSE","s"]`
		}
		if !strings.Contains(string(message), want) {
			t.Fatalf("message %d: %.120s, want %s", i, message, want)
		}
	}
}

func TestLimitZeroIsChecked(t *testing.T) {
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.RejectFilter = append(rl.RejectFilter, func(_ context.Context, f nostr.Filter) (bool, string) {
			return f.Kinds[0] == 1, "no"
		})
	})
	c := dial()
	if got := answerTo(t, c, `["REQ","s",{"kinds":[1],"limit":0}]`); got != `["CLOSED","s","blocked: no"]` {
		t.Errorf("refused filter: %s", got)
	}
	if got := answerTo(t, c, `["REQ","s",{"kinds":[2],"limit":0}]`); got != `["EOSE","s"]` {
		t.Errorf("allowed filter: %s", got)
	}
	waitForListeners(t, rl, 1)
}

func TestReadsAreLimited(t *testing.T) {
	var refused atomic.Int32
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		if rl.MaxReads != 512 || rl.MaxFilters != 100 {
			t.Errorf("limits %d and %d", rl.MaxReads, rl.MaxFilters)
		}
		rl.MaxReads, rl.MaxFilters = 2, 3
		rl.OnReadRefused = func() { refused.Add(1) }
	})
	c := dial()
	for _, step := range []struct{ ask, want string }{
		{`["REQ","a",{"kinds":[1]}]`, `["EOSE","a"]`},
		{`["REQ","b",{"kinds":[1]}]`, `["EOSE","b"]`},
		{`["REQ","c",{"kinds":[1]}]`, `["CLOSED","c","rate-limited:`},
		{`["REQ","b",{"kinds":[2]}]`, `["EOSE","b"]`}, // replaces its own
		{`["REQ","a",{},{},{},{}]`, `["CLOSED","a","invalid:`},
		{`["REQ","c",{"kinds":[1]}]`, `["EOSE","c"]`}, // a was closed
	} {
		if got := answerTo(t, c, step.ask); !strings.HasPrefix(got, step.want) {
			t.Errorf("%s: %s, want %s", step.ask, got, step.want)
		}
	}
	waitForListeners(t, rl, 2)
	if n := refused.Load(); n != 2 {
		t.Errorf("counted %d refusals, want 2", n)
	}
}

// A client that takes nothing has at most four reads running, and little of
// what they found waits for it. Others are answered meanwhile.
func TestASlowClientHoldsFewReads(t *testing.T) {
	var running, most, passedOn atomic.Int32
	query := func(ctx context.Context, f nostr.Filter) (chan *nostr.Event, error) {
		ch := make(chan *nostr.Event)
		if f.Kinds[0] == 2 {
			close(ch)
			return ch, nil
		}
		if n := running.Add(1); n > most.Load() {
			most.Store(n)
		}
		go func() {
			defer close(ch)
			defer running.Add(-1)
			for range 50 {
				select {
				case ch <- &nostr.Event{Kind: 1, Content: strings.Repeat("x", 400_000), Tags: nostr.Tags{}}:
					passedOn.Add(1)
				case <-ctx.Done():
					return
				}
			}
		}()
		return ch, nil
	}
	_, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.WriteWait = time.Hour
		rl.QueryEvents = append(rl.QueryEvents, query)
	})
	slow, other := dial(), dial()
	for i := range 25 {
		if err := slow.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`["REQ","s%d",{"kinds":[1]}]`, i))); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(10 * time.Second); running.Load() < 4 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if n := most.Load(); n != 4 {
		t.Errorf("%d reads at once, want 4", n)
	}
	// Two wait, one is being written, each read has one in hand, and the
	// socket's buffers take a few.
	if n := passedOn.Load(); n > 20 {
		t.Errorf("%d events of 400 KB were taken from the store", n)
	}
	if got := answerTo(t, other, `["REQ","o",{"kinds":[2]}]`); got != `["EOSE","o"]` {
		t.Errorf("another client: %s", got)
	}
	_ = slow.Close()
	for deadline := time.Now().Add(10 * time.Second); running.Load() > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d reads still running after the client left", running.Load())
		}
	}
}

// What a client may not ask for does not reach it as a new event either.
func TestNewEventsFollowTheNarrowedFilter(t *testing.T) {
	rl, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.OverwriteFilter = append(rl.OverwriteFilter, func(_ context.Context, f *nostr.Filter) { f.Kinds = []int{1} })
	})
	c := dial()
	if got := answerTo(t, c, `["REQ","s",{"kinds":[1,4]}]`); got != `["EOSE","s"]` {
		t.Fatal(got)
	}
	waitForListeners(t, rl, 1)
	rl.BroadcastEvent(&nostr.Event{Kind: 4, Content: "private", Tags: nostr.Tags{}})
	rl.BroadcastEvent(&nostr.Event{Kind: 1, Content: "public", Tags: nostr.Tags{}})
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, got, err := c.ReadMessage(); err != nil || !strings.Contains(string(got), "public") {
		t.Errorf("first came %s %v", got, err)
	}
}

// An event saved while a REQ's query runs is a new one for it.
func TestAnEventDuringTheQueryArrives(t *testing.T) {
	_, dial := writeDeadlineRelay(t, func(rl *khatru.Relay) {
		rl.QueryEvents = append(rl.QueryEvents, func(context.Context, nostr.Filter) (chan *nostr.Event, error) {
			rl.BroadcastEvent(&nostr.Event{Kind: 1, Content: "meanwhile", Tags: nostr.Tags{}})
			ch := make(chan *nostr.Event)
			close(ch)
			return ch, nil
		})
	})
	c := dial()
	got := answerTo(t, c, `["REQ","s",{"kinds":[1]}]`)
	if !strings.Contains(got, "meanwhile") {
		_, second, _ := c.ReadMessage()
		got += string(second)
	}
	if !strings.Contains(got, "meanwhile") {
		t.Errorf("got %s", got)
	}
}
