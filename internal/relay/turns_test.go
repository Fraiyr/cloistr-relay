package relay

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/eventstore/postgresql"
	"github.com/fiatjaf/khatru"
	"github.com/jmoiron/sqlx"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/config"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/readturns"
	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

// Reads and counts wait for a turn, are refused in plain words when none comes, and
// never look like an empty answer.
func TestReadsWaitForATurn(t *testing.T) {
	db := sqlx.NewDb(testdb.Open(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable"), "postgres")
	store := &postgresql.PostgresBackend{DB: db, QueryLimit: 100, QueryIDsLimit: 100, QueryAuthorsLimit: 100, QueryKindsLimit: 50, QueryTagsLimit: 100}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	most, wait, client := readturns.Pod.Most, readturns.Pod.Wait, readturns.Pod.Client
	readturns.Pod.Most, readturns.Pod.Wait = 1, 100*time.Millisecond
	readturns.Pod.Client = func(ctx context.Context) (string, any) { return "one address", khatru.GetConnection(ctx) }
	defer func() {
		readturns.Pod.Most, readturns.Pod.Wait, readturns.Pod.Client = most, wait, client
	}()

	server := httptest.NewServer(NewRelayWithOptions(&config.Config{MaxMessageSize: 1 << 20}, store, nil, nil, nil))
	defer server.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	defer func() { _ = conn.Close() }()
	ask := func(kind string) []any {
		t.Helper()
		if err := conn.WriteJSON([]any{kind, "q", nostr.Filter{Kinds: []int{1}, Limit: 1, Authors: []string{strings.Repeat("0", 64)}}}); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		var answer []any
		if err := conn.ReadJSON(&answer); err != nil {
			t.Fatal(err)
		}
		return answer
	}
	done, err := readturns.Pod.Take(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"REQ", "COUNT"} {
		if answer := ask(kind); answer[0] != "CLOSED" || !strings.HasPrefix(answer[2].(string), "rate-limited: too many questions") {
			t.Errorf("%s without a turn: %v", kind, answer)
		}
	}
	done()
	if answer := ask("REQ"); answer[0] != "EOSE" {
		t.Errorf("with a turn: %v", answer)
	}
	if answer := ask("COUNT"); answer[0] != "COUNT" {
		t.Errorf("with a turn: %v", answer)
	}
	if n := readturns.Pod.Waiting(); n != 0 {
		t.Errorf("%d wait", n)
	}
}
