package management

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// What the admin page says is true: each call is made as the console makes it, signed
// and from a browser's page, and then the relay itself is asked.
func TestWhatTheAdminPageSaysIsTrue(t *testing.T) {
	db := testDB(t)
	clean := func() {
		freshAccessTables(t, db)
		for _, table := range []string{"management_blocked_ips", "management_relay_settings"} {
			if _, err := db.Exec("DELETE FROM " + table); err != nil {
				t.Fatal(err)
			}
		}
	}
	admin := nostr.GeneratePrivateKey()
	adminKey, _ := nostr.GetPublicKey(admin)
	store := NewStore(db)
	store.AllowedOnly = true
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	clean()
	defer clean()
	if err := store.SetNeverBlocked([]string{"198.51.100.0/24"}); err != nil {
		t.Fatal(err)
	}
	r := khatru.NewRelay()
	r.Info.Name, r.Info.Description = "configured", "configured too"
	r.StoreEvent = append(r.StoreEvent, func(context.Context, *nostr.Event) error { return nil })
	RegisterBanHandlers(r, store, nil)
	RegisterIPBlocks(r, store)
	RegisterSettings(r, store)
	const console = "https://admin.example.org"
	mux, api := http.NewServeMux(), http.NewServeMux()
	NewAPIHandler(store, []string{adminKey}).RegisterRoutes(api)
	mux.Handle("/management", ForConsole([]string{console}, NewHandler(store, []string{adminKey})))
	mux.Handle("/api/admin/", ForConsole([]string{console}, api))
	mux.Handle("/", r)
	server := httptest.NewServer(mux)
	defer server.Close()
	SetAuthOrigins([]string{server.URL})
	defer SetAuthOrigins([]string{"http://localhost:3334", "http://relay.test"})

	request := func(method, path, signedURL, origin, body string) (*http.Response, string) {
		t.Helper()
		req, _ := http.NewRequest(method, server.URL+path, strings.NewReader(body))
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", "application/nostr+json+rpc")
		if signedURL != "" {
			sum := sha256.Sum256([]byte(body))
			auth := nostr.Event{Kind: AuthEventKind, CreatedAt: nostr.Now(), Content: nostr.GeneratePrivateKey()[:8], Tags: nostr.Tags{{"u", signedURL}, {"method", method}, {"payload", hex.EncodeToString(sum[:])}}}
			if err := auth.Sign(admin); err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(auth)
			req.Header.Set("Authorization", "Nostr "+base64.StdEncoding.EncodeToString(b))
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp, string(bytes.TrimSpace(b))
	}
	call := func(method string, params ...any) string {
		t.Helper()
		if params == nil {
			params = []any{}
		}
		body, _ := json.Marshal(map[string]any{"method": method, "params": params})
		_, answer := request("POST", "/management", server.URL+"/management", console, string(body))
		return answer
	}
	must := func(method string, params ...any) {
		t.Helper()
		if answer := call(method, params...); answer != `{"result":true}` {
			t.Fatalf("%s: %s", method, answer)
		}
	}
	dial := func(address string) (*websocket.Conn, bool) {
		t.Helper()
		conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), http.Header{"X-Real-Ip": {address}, "X-Forwarded-For": {"203.0.113.200"}})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err != nil {
			return nil, false
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn, true
	}
	writer := nostr.GeneratePrivateKey()
	writerKey, _ := nostr.GetPublicKey(writer)
	publishes := func(evt nostr.Event) bool {
		t.Helper()
		conn, ok := dial("203.0.113.1")
		if !ok {
			t.Fatal("no connection")
		}
		_ = conn.WriteJSON([]any{"EVENT", evt})
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		var answer []any
		if err := conn.ReadJSON(&answer); err != nil {
			t.Fatal(err)
		}
		return answer[2].(bool)
	}
	note := func(kind int) nostr.Event {
		evt := nostr.Event{Kind: kind, CreatedAt: nostr.Now(), Content: nostr.GeneratePrivateKey()}
		_ = evt.Sign(writer)
		return evt
	}
	is := func(what string, got, want bool) {
		t.Helper()
		if got != want {
			t.Errorf("%s: %v, want %v", what, got, want)
		}
	}

	// A browser on the console's page may ask, one on another page may not; the
	// question beforehand needs no signature, and errors can be read too.
	for origin, allowed := range map[string]bool{console: true, "https://evil.example": false, "null": false, console + ".evil.example": false} {
		for _, path := range []string{"/management", "/api/admin/events?limit=5"} {
			resp, _ := request("OPTIONS", path, "", origin, "")
			is("asked beforehand from "+origin+" for "+path, resp.StatusCode == http.StatusNoContent && resp.Header.Get("Access-Control-Allow-Origin") == origin &&
				resp.Header.Get("Access-Control-Allow-Headers") == "Authorization, Content-Type" && resp.Header.Get("Access-Control-Allow-Methods") == "GET, POST", allowed)
			resp, _ = request("GET", path, "", origin, "")
			is("an error readable from "+origin, resp.Header.Get("Access-Control-Allow-Origin") == origin && resp.StatusCode >= 400, allowed)
			if got := resp.Header.Get("Access-Control-Allow-Origin"); !allowed && got != "" {
				t.Errorf("another page is allowed: %q", got)
			}
		}
	}

	// The signature covers the query.
	for signed, accepted := range map[string]bool{"/api/admin/events?limit=5": true, "/api/admin/events": false, "/api/admin/events?limit=50": false, "/api/admin/stats?limit=5": false} {
		resp, body := request("GET", "/api/admin/events?limit=5", server.URL+signed, console, "")
		is("signed for "+signed+" "+body[:min(60, len(body))], resp.StatusCode == http.StatusOK, accepted)
	}

	// Empty lists are lists.
	for _, method := range []string{"listbannedpubkeys", "listallowedpubkeys", "listbannedevents", "listallowedkinds", "listblockedips", "listeventsneedingmoderation", "listratelimitexemptions"} {
		if answer := call(method); answer != `{"result":[]}` && method != "listeventsneedingmoderation" {
			t.Errorf("%s with nothing in it: %s", method, answer)
		}
	}
	if answer := call("supportedmethods"); !strings.Contains(answer, `"disallowpubkey"`) {
		t.Errorf("supported: %s", answer)
	}

	// Allowed pubkeys, with the switch on.
	is("nobody is on the list: publishes", publishes(note(1)), false)
	must("allowpubkey", writerKey)
	is("on the list: publishes", publishes(note(1)), true)
	must("disallowpubkey", writerKey)
	is("taken off the list: publishes", publishes(note(1)), false)
	must("allowpubkey", writerKey)

	must("banpubkey", writerKey, "spam")
	is("banned: publishes", publishes(note(1)), false)
	must("unbanpubkey", writerKey)
	evt := note(1)
	must("banevent", evt.ID, "x")
	is("a banned event is taken", publishes(evt), false)
	is("another one is taken", publishes(note(1)), true)
	must("unbanevent", evt.ID)
	is("the event, no longer banned, is taken", publishes(evt), true)
	must("allowkind", 7)
	is("a kind that is not among the allowed ones is taken", publishes(note(1)), false)
	is("one that is, is taken", publishes(note(7)), true)
	must("disallowkind", 7)
	is("no kinds listed: every kind is taken", publishes(note(1)), true)

	// Blocked addresses: new connections, and those that are open.
	connects := func(address string) bool { _, ok := dial(address); return ok }
	open, _ := dial("203.0.113.9")
	other, _ := dial("203.0.113.10")
	is("before, connects", open != nil && other != nil, true)
	must("blockip", "203.0.113.9", "x")
	_ = open.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, err := open.ReadMessage()
	is("the open connection is ended", err != nil && !strings.Contains(err.Error(), "timeout"), true)
	_ = other.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = other.ReadMessage()
	is("another address stays connected", err != nil && strings.Contains(err.Error(), "timeout"), true)
	is("blocked, connects", connects("203.0.113.9"), false)
	is("another address, which says it is forwarded for somebody, connects", connects("203.0.113.10"), true)
	must("unblockip", "203.0.113.9")
	is("no longer blocked, connects", connects("203.0.113.9"), true)
	must("blockip", "2001:db8:1:2::5", "x")
	is("its neighbour in the same /64 connects", connects("2001:db8:1:2:ffff::1"), false)
	is("the next /64 connects", connects("2001:db8:1:3::5"), true)
	must("unblockip", "2001:db8:1:2::5")
	is("the /64, no longer blocked, connects", connects("2001:db8:1:2::5"), true)
	must("blockip", "203.0.113.0/28", "x")
	is("in a blocked range, connects", connects("203.0.113.15"), false)
	must("unblockip", "203.0.113.0/28")
	for _, address := range []string{"10.1.2.3", "127.0.0.1", "::1", "::ffff:10.0.0.1", "198.51.100.7", "0.0.0.0/0", "172.0.0.0/8", "::/0", "fd00::1", "nothing", ""} {
		if answer := call("blockip", address, "x"); !strings.Contains(answer, "error") {
			t.Errorf("%q could be blocked: %s", address, answer)
		}
	}
	// What was saved before anything was checked does no harm.
	if _, err := db.Exec(`INSERT INTO management_blocked_ips (ip) VALUES ('10.0.0.0/8'), ('nonsense')`); err != nil {
		t.Fatal(err)
	}
	if err := store.RefreshAccess(context.Background()); err != nil {
		t.Fatal(err)
	}
	is("in-house, connects", connects("10.0.0.169"), true)
	must("unblockip", "nonsense")

	// Name, description and icon.
	info := func() (name, description, icon string) {
		req, _ := http.NewRequest("GET", server.URL, nil)
		req.Header.Set("Accept", "application/nostr+json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var got struct{ Name, Description, Icon string }
		if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		return got.Name, got.Description, got.Icon
	}
	if name, description, _ := info(); name != "configured" || description != "configured too" {
		t.Errorf("nothing set: %q %q", name, description)
	}
	must("changerelayname", "ours")
	must("changerelaydescription", "what it is for")
	must("changerelayicon", "https://example.org/i.png")
	if name, description, icon := info(); name != "ours" || description != "what it is for" || icon != "https://example.org/i.png" {
		t.Errorf("set: %q %q %q", name, description, icon)
	}
	must("changerelayname", "")
	if name, _, _ := info(); name != "configured" {
		t.Errorf("cleared: %q", name)
	}
}

func TestConsoleOriginsAreWholeOnes(t *testing.T) {
	for origin, good := range map[string]bool{"https://admin.example.org": true, "http://localhost:5173": true, "*": false, "https://admin.example.org/": false, "admin.example.org": false, "https://a.example/x": false, "": false} {
		if err := CheckOrigins([]string{origin}); (err == nil) != good {
			t.Errorf("%q: %v", origin, err)
		}
	}
}
