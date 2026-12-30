package relay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// A client that reads before it replaces must be able to tell "nothing there"
// from "could not read": EOSE or a COUNT may only follow a read that worked.

const secret = `failed to fetch events using query "SELECT id FROM event": pq: boom`

func one(context.Context, nostr.Filter) (chan *nostr.Event, error) {
	ch := make(chan *nostr.Event, 1)
	ch <- &nostr.Event{ID: strings.Repeat("1", 64), PubKey: strings.Repeat("2", 64), Tags: nostr.Tags{}, Sig: strings.Repeat("3", 128)}
	close(ch)
	return ch, nil
}

func broken(context.Context, nostr.Filter) (chan *nostr.Event, error) {
	return nil, errors.New(secret)
}

// ask sends one message to a relay and returns the labels and texts of what
// comes back until the read is answered, plus a moment for anything after it.
func ask(t *testing.T, setup func(*khatru.Relay), message string) [][]json.RawMessage {
	t.Helper()
	r := khatru.NewRelay()
	answerFailedReads(r)
	setup(r)
	srv := httptest.NewServer(r)
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
		t.Fatal(err)
	}
	var got [][]json.RawMessage
	wait := 5 * time.Second
	for {
		_ = conn.SetReadDeadline(time.Now().Add(wait))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return got
		}
		var parts []json.RawMessage
		if err := json.Unmarshal(data, &parts); err != nil {
			t.Fatalf("not a nostr message: %s", data)
		}
		got = append(got, parts)
		switch string(parts[0]) {
		case `"EOSE"`, `"CLOSED"`, `"COUNT"`, `"NEG-ERROR"`, `"NEG-MSG"`:
			wait = 300 * time.Millisecond
		}
	}
}

func labels(got [][]json.RawMessage) string {
	var out []string
	for _, m := range got {
		out = append(out, strings.Trim(string(m[0]), `"`))
	}
	return strings.Join(out, " ")
}

func wantClosed(t *testing.T, got [][]json.RawMessage, labelsWanted, prefix string) {
	t.Helper()
	if l := labels(got); l != labelsWanted {
		t.Fatalf("answers %q, want %q", l, labelsWanted)
	}
	last := got[len(got)-1]
	var reason string
	_ = json.Unmarshal(last[len(last)-1], &reason)
	if !strings.HasPrefix(reason, prefix) {
		t.Errorf("reason %q, want %q...", reason, prefix)
	}
	for _, m := range got {
		for _, part := range m {
			if s := string(part); strings.Contains(s, "SELECT") || strings.Contains(s, "pq:") {
				t.Errorf("the database's own words reach the client: %s", s)
			}
		}
	}
}

const couldNotRead = "error: could not read, try again"

func TestFailedReadIsClosedNotEmpty(t *testing.T) {
	query := func(q ...func(context.Context, nostr.Filter) (chan *nostr.Event, error)) func(*khatru.Relay) {
		return func(r *khatru.Relay) { r.QueryEvents = q }
	}
	t.Run("the query fails", func(t *testing.T) {
		wantClosed(t, ask(t, query(broken), `["REQ","s",{"kinds":[1]}]`), "CLOSED", couldNotRead)
	})
	t.Run("one of two filters fails", func(t *testing.T) {
		byKind := func(ctx context.Context, f nostr.Filter) (chan *nostr.Event, error) {
			if f.Kinds[0] == 2 {
				return broken(ctx, f)
			}
			return one(ctx, f)
		}
		got := ask(t, query(byKind), `["REQ","s",{"kinds":[1]},{"kinds":[2]}]`)
		if strings.Contains(labels(got), "EOSE") || !strings.Contains(labels(got), "CLOSED") {
			t.Fatalf("answers %q", labels(got))
		}
	})
	t.Run("the stream breaks off", func(t *testing.T) {
		breaks := func(ctx context.Context, f nostr.Filter) (chan *nostr.Event, error) {
			ch := make(chan *nostr.Event)
			go func() {
				defer close(ch)
				src, _ := one(ctx, f)
				ch <- <-src
				khatru.FailRead(ctx, errors.New(secret))
			}()
			return ch, nil
		}
		wantClosed(t, ask(t, query(breaks), `["REQ","s",{"kinds":[1]}]`), "EVENT CLOSED", couldNotRead)
	})
	t.Run("a filter the store will not take", func(t *testing.T) {
		tooMany := func(context.Context, nostr.Filter) (chan *nostr.Event, error) { return nil, postgresql.TooManyIDs }
		wantClosed(t, ask(t, query(tooMany), `["REQ","s",{"kinds":[1]}]`), "CLOSED", "invalid: too many ids")
	})
	t.Run("sync", func(t *testing.T) {
		got := ask(t, func(r *khatru.Relay) { r.Negentropy = true; r.QueryEvents = append(r.QueryEvents, broken) }, `["NEG-OPEN","s",{"kinds":[1]},"6100000200"]`)
		// go-nostr's spelling; NIP-77 says NEG-ERR.
		wantClosed(t, got, "NEG-ERROR", couldNotRead)
	})
	t.Run("control: a read that works", func(t *testing.T) {
		if l := labels(ask(t, query(one), `["REQ","s",{"kinds":[1]}]`)); l != "EVENT EOSE" {
			t.Fatalf("answers %q", l)
		}
	})
}

func TestFailedCountIsClosedNotZero(t *testing.T) {
	count := func(n int64, err error) func(*khatru.Relay) {
		return func(r *khatru.Relay) {
			r.CountEvents = append(r.CountEvents, func(context.Context, nostr.Filter) (int64, error) { return n, err })
		}
	}
	// #e with one value and one kind may take the HyperLogLog path.
	for _, filter := range []string{`{"kinds":[1]}`, `{"kinds":[7],"#e":["` + strings.Repeat("a", 64) + `"]}`} {
		wantClosed(t, ask(t, count(0, errors.New(secret)), `["COUNT","s",`+filter+`]`), "CLOSED", couldNotRead)
	}
	refuse := func(r *khatru.Relay) {
		count(3, nil)(r)
		r.RejectCountFilter = append(r.RejectCountFilter, func(context.Context, nostr.Filter) (bool, string) { return true, "blocked: no" })
	}
	wantClosed(t, ask(t, refuse, `["COUNT","s",{"kinds":[1]}]`), "CLOSED", "blocked: no")
	// Upstream answered 0 for the second one, whatever was stored.
	for _, filter := range []string{`{"kinds":[1]}`, `{"kinds":[7],"#e":["` + strings.Repeat("a", 64) + `"]}`} {
		got := ask(t, count(3, nil), `["COUNT","s",`+filter+`]`)
		if labels(got) != "COUNT" || !strings.Contains(string(got[0][2]), `"count":3`) {
			t.Fatalf("%s: %s", filter, got)
		}
	}
}

func TestNulInAFilterIsInvalid(t *testing.T) {
	asked := false
	setup := func(r *khatru.Relay) {
		r.QueryEvents = append(r.QueryEvents, func(ctx context.Context, f nostr.Filter) (chan *nostr.Event, error) { asked = true; return one(ctx, f) })
		r.CountEvents = append(r.CountEvents, func(context.Context, nostr.Filter) (int64, error) { asked = true; return 1, nil })
	}
	nul := `\u0000`
	for _, filter := range []string{`{"#d":["a` + nul + `"]}`, `{"search":"a` + nul + `"}`} {
		for _, verb := range []string{"REQ", "COUNT"} {
			wantClosed(t, ask(t, setup, `["`+verb+`","s",`+filter+`]`), "CLOSED", "invalid:")
		}
	}
	if asked {
		t.Error("the store was asked")
	}
}

// connect opens a connection to a relay whose reads of kind 1 last until they
// are cancelled and then wait for release; all other reads end at once.
func connect(t *testing.T, release chan struct{}) (send func(string), read func(time.Duration) string) {
	t.Helper()
	r := khatru.NewRelay()
	answerFailedReads(r)
	r.QueryEvents = append(r.QueryEvents, func(ctx context.Context, f nostr.Filter) (chan *nostr.Event, error) {
		ch := make(chan *nostr.Event)
		go func() {
			defer close(ch)
			if f.Kinds[0] == 1 {
				<-ctx.Done()
				<-release
			}
		}()
		return ch, nil
	})
	return dial(t, r)
}

func dial(t *testing.T, r *khatru.Relay) (send func(string), read func(time.Duration) string) {
	t.Helper()
	srv := httptest.NewServer(r)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(); srv.Close() })
	send = func(message string) {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
			t.Fatal(err)
		}
	}
	read = func(wait time.Duration) string {
		_ = conn.SetReadDeadline(time.Now().Add(wait))
		_, data, _ := conn.ReadMessage()
		return strings.TrimSpace(string(data))
	}
	return send, read
}

// A client may reuse a subscription's name, with or without a CLOSE between.
// The end of the read it gave up must not arrive under that name: it would look
// like the end of the new one, with nothing found.
func TestCancelledReadSaysNothing(t *testing.T) {
	for _, between := range []string{`["CLOSE","s"]`, ""} {
		release := make(chan struct{})
		send, read := connect(t, release)
		send(`["REQ","s",{"kinds":[1]}]`)
		if between != "" {
			send(between)
		}
		send(`["REQ","s",{"kinds":[2]}]`)
		if got := read(5 * time.Second); got != `["EOSE","s"]` {
			t.Fatalf("new read: got %q", got)
		}
		close(release)
		if got := read(200 * time.Millisecond); got != "" {
			t.Errorf("between %q: the cancelled read answered %s", between, got)
		}
	}
}

// Messages are handled side by side, but a CLOSE must not overtake the REQ
// before it or hit the one after it: that REQ would never be answered.
func TestEveryNewReadIsAnswered(t *testing.T) {
	release := make(chan struct{})
	close(release)
	send, read := connect(t, release)
	for i := range 500 {
		send(`["REQ","s",{"kinds":[1]}]`)
		send(`["CLOSE","s"]`)
		send(`["REQ","s",{"kinds":[2]}]`)
		if got := read(5 * time.Second); got != `["EOSE","s"]` {
			t.Fatalf("round %d: got %q", i, got)
		}
	}
	if got := read(200 * time.Millisecond); got != "" {
		t.Errorf("one answer too many: %s", got)
	}
}

// The same for a refusal: it takes time too, and must not close the new read.
func TestCancelledReadIsNotRefused(t *testing.T) {
	refusing, release := make(chan struct{}), make(chan struct{})
	r := khatru.NewRelay()
	r.RejectFilter = append(r.RejectFilter, func(_ context.Context, f nostr.Filter) (bool, string) {
		if f.Kinds[0] == 1 {
			close(refusing)
			<-release
			return true, "no"
		}
		return false, ""
	})
	send, read := dial(t, r)
	send(`["REQ","s",{"kinds":[1]}]`)
	<-refusing
	send(`["REQ","s",{"kinds":[2]}]`)
	if got := read(5 * time.Second); got != `["EOSE","s"]` {
		t.Fatalf("new read: got %q", got)
	}
	close(release)
	if got := read(200 * time.Millisecond); got != "" {
		t.Errorf("the replaced read answered %s", got)
	}
}
