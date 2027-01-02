package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	_ "github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/testdb"
)

// relayProcess is the relay as it is shipped, run with env, and all it logs.
type relayProcess struct {
	cmd  *exec.Cmd
	logs string // file
}

func (p relayProcess) stop(t *testing.T) string {
	t.Helper()
	_ = p.cmd.Process.Signal(os.Interrupt)
	done := make(chan struct{})
	go func() { _ = p.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		_ = p.cmd.Process.Kill()
		<-done
	}
	out, err := os.ReadFile(p.logs)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// logClient is a connection to the relay from a given address.
type logClient struct {
	t    *testing.T
	conn *websocket.Conn
	url  string
}

func (c logClient) send(v ...any) {
	c.t.Helper()
	if err := c.conn.WriteJSON(v); err != nil {
		c.t.Fatal(err)
	}
}

// answer waits for a message of one of these types and returns it.
func (c logClient) answer(types ...string) []any {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	for {
		var m []any
		if err := c.conn.ReadJSON(&m); err != nil {
			c.t.Fatalf("waiting for %v: %v", types, err)
		}
		for _, want := range types {
			if m[0] == want {
				return m
			}
		}
	}
}

// publish sends evt, signing in as key if asked to, and returns whether it was taken.
func (c logClient) publish(key string, evt nostr.Event) bool {
	c.t.Helper()
	for range 2 {
		c.send("EVENT", evt)
		challenge := ""
		m := c.answer("OK", "AUTH")
		if m[0] == "AUTH" {
			challenge = m[1].(string)
			m = c.answer("OK")
		}
		if ok := m[2].(bool); ok || !strings.HasPrefix(m[3].(string), "auth-required") {
			return ok
		}
		if challenge == "" {
			challenge = c.answer("AUTH")[1].(string)
		}
		c.signIn(key, challenge)
	}
	return false
}

func (c logClient) signIn(key, challenge string) {
	c.t.Helper()
	c.send("AUTH", signed(c.t, key, 22242, "", nostr.Tag{"relay", c.url}, nostr.Tag{"challenge", challenge}))
	if m := c.answer("OK"); m[2] != true {
		c.t.Fatalf("sign-in: %v", m)
	}
}

func signed(t *testing.T, key string, kind int, content string, tags ...nostr.Tag) nostr.Event {
	t.Helper()
	evt := nostr.Event{Kind: kind, CreatedAt: nostr.Now(), Content: content, Tags: append(nostr.Tags{}, tags...)}
	if err := evt.Sign(key); err != nil {
		t.Fatal(err)
	}
	return evt
}

// The relay as it is shipped goes through what people do with it, at the most
// talkative level, and nothing that tells who they are or what they said is in
// any line it wrote.
func TestLogsHoldNothingAboutPeople(t *testing.T) {
	admin, err := url.Parse(testdb.URL(t, "postgres://postgres:postgres@localhost:5450/nostr_test?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("postgres", admin.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	name := fmt.Sprintf("relay_logs_%d", time.Now().UnixNano())
	if _, err := db.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })

	dir := t.TempDir()
	bin := filepath.Join(dir, "relay")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	password, _ := admin.User.Password()
	adminKey, writer, reader, once, banned := nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey(), nostr.GeneratePrivateKey()
	pub := func(key string) string { pk, _ := nostr.GetPublicKey(key); return pk }
	wsURL := fmt.Sprintf("ws://127.0.0.1:%d", port)
	run := func(file string, env ...string) relayProcess {
		out, err := os.Create(filepath.Join(dir, file))
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin)
		cmd.Stdout, cmd.Stderr = out, out
		cmd.Env = append([]string{
			"PATH=" + os.Getenv("PATH"), "LOG_LEVEL=debug", "LOG_FORMAT=json", fmt.Sprintf("RELAY_PORT=%d", port), "RELAY_URL=" + wsURL,
			"DB_HOST=" + admin.Hostname(), "DB_PORT=" + admin.Port(), "DB_USER=" + admin.User.Username(), "DB_PASSWORD=" + password, "DB_NAME=" + name,
			"AUTH_POLICY=auth-write", "GIFTWRAP_REQUIRE_AUTH=false", "ADMIN_PUBKEYS=" + pub(adminKey), "MAX_CONNECTIONS_PER_IP=2", "PRIVATE_PROJECTS=true",
		}, env...)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		_ = out.Close()
		return relayProcess{cmd, out.Name()}
	}

	relay := run("main.log", "CACHE_URL=redis://:cachesecret/word@127.0.0.1:1/0")
	stopped := false
	defer func() {
		if !stopped {
			t.Logf("%s", relay.stop(t))
		}
	}()
	ready := false
	for range 300 {
		if resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/ready", port)); err == nil {
			_ = resp.Body.Close()
			if ready = resp.StatusCode == http.StatusOK; ready {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatal("the relay did not get ready")
	}
	dialFrom := func(ip string) (*websocket.Conn, error) {
		conn, resp, err := websocket.DefaultDialer.DialContext(context.Background(), wsURL, http.Header{"X-Real-IP": {ip}, "User-Agent": {"Tellingbrowser/9.9"}})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return conn, err
	}
	dial := func(ip string) logClient {
		conn, err := dialFrom(ip)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return logClient{t, conn, wsURL}
	}

	// Public things, a refusal, a search, a deletion.
	c := dial("203.0.113.77")
	note := signed(t, writer, 1, "tellingcontent of a note")
	named := []nostr.Event{note,
		signed(t, writer, 0, `{"name":"Tellingname","nip05":"telling@mail.example"}`),
		signed(t, writer, 3, "", nostr.Tag{"p", pub(reader)}),
		signed(t, writer, 30078, "x", nostr.Tag{"d", "tellingfile.pdf"}),
		signed(t, writer, 24133, "signer traffic", nostr.Tag{"p", pub(reader)}),
		signed(t, writer, 5, "", nostr.Tag{"e", note.ID}),
	}
	for _, evt := range named {
		if !c.publish(writer, evt) {
			t.Errorf("kind %d refused", evt.Kind)
		}
	}
	foreign := signed(t, banned, 1, "by another key")
	if c.publish(writer, foreign) {
		t.Error("took another's event")
	}
	c.send("REQ", "s", map[string]any{"kinds": []int{1}, "search": "tellingsearch words"})
	c.answer("EOSE", "CLOSED")

	// Private messages: one that names its reader, and one of a thread.
	w := dial("198.51.100.66")
	toReader := signed(t, once, 1059, "sealed", nostr.Tag{"p", pub(reader)})
	thread := signed(t, once, 1059, "sealed", nostr.Tag{"t", "tellingbucket"})
	for _, evt := range []nostr.Event{toReader, thread} {
		if !w.publish(once, evt) {
			t.Error("private message refused")
		}
	}
	// Asked for more than private messages: an answer, and a request to sign in.
	for _, filter := range []map[string]any{{"#p": []string{pub(reader)}}, {"kinds": []int{1, 1059}, "#p": []string{pub(reader)}}} {
		mixed := dial("198.51.100.98")
		mixed.send("REQ", "m", filter)
		asked, served := false, false
		for !asked || !served {
			switch m := mixed.answer("AUTH", "EOSE", "CLOSED", "EVENT"); m[0] {
			case "AUTH":
				asked = true
			case "EOSE":
				served = true
			case "EVENT":
				if m[2].(map[string]any)["id"] == toReader.ID {
					t.Error("not signed in, among others: got the private message")
				}
			default:
				t.Fatalf("%v refused: %v", filter, m)
			}
		}
		_ = mixed.conn.Close()
	}
	// A short answer must not tell that something was left out: an older post and,
	// after it, a private message and a second post the author asked to be found by.
	older := signed(t, writer, 1, "tellingcontent, older")
	older.CreatedAt -= 100
	if err := older.Sign(writer); err != nil {
		t.Fatal(err)
	}
	old := signed(t, writer, 4, "sealed?iv=x", nostr.Tag{"p", pub(reader)})
	old.CreatedAt -= 50
	if err := old.Sign(writer); err != nil {
		t.Fatal(err)
	}
	for _, evt := range []nostr.Event{older, old} {
		if !c.publish(writer, evt) {
			t.Fatalf("kind %d refused", evt.Kind)
		}
	}
	// A private project.
	project := "tellingproject-" + pub(writer)[:16] + "-01234567"
	details := signed(t, writer, 39000, "", nostr.Tag{"d", project}, nostr.Tag{"name", "Tellingname"}, nostr.Tag{"private"})
	inside := signed(t, writer, 9, "tellingcontent", nostr.Tag{"h", project})
	for _, evt := range []nostr.Event{details, inside} {
		if !c.publish(writer, evt) {
			t.Fatalf("kind %d refused", evt.Kind)
		}
	}
	prying := dial("198.51.100.97")
	prying.send("REQ", "h", map[string]any{"ids": []string{details.ID, inside.ID}})
	if m := prying.answer("EVENT", "EOSE", "CLOSED"); m[0] != "EOSE" {
		t.Errorf("a stranger asks for a private project: %v", m[0])
	}
	c.send("REQ", "h", map[string]any{"#h": []string{project}})
	if m := c.answer("EVENT", "EOSE", "CLOSED"); m[0] != "EVENT" {
		t.Errorf("its owner asks for a private project: %v", m[0])
	}
	prying.send("REQ", "p", map[string]any{"authors": []string{pub(writer)}, "limit": 1, "until": old.CreatedAt})
	if m := prying.answer("EVENT", "EOSE", "CLOSED"); m[0] != "EVENT" || m[2].(map[string]any)["id"] != older.ID {
		t.Errorf("one post from before a private message: %v, want the older post", m[0])
	}
	_ = prying.conn.Close()
	named = append(named, older, old, details, inside)

	r := dial("198.51.100.99")
	read := func(filter map[string]any) (ids []string, closed string) {
		r.send("REQ", "r", filter)
		for {
			switch m := r.answer("EVENT", "EOSE", "CLOSED"); m[0] {
			case "EVENT":
				ids = append(ids, m[2].(map[string]any)["id"].(string))
			case "EOSE":
				r.send("CLOSE", "r")
				return ids, ""
			default:
				return ids, m[2].(string)
			}
		}
	}
	own := map[string]any{"kinds": []int{1059}, "#p": []string{pub(reader)}}
	r.send("REQ", "r", own)
	challenge := ""
	m := r.answer("CLOSED", "AUTH", "EOSE")
	if m[0] == "AUTH" {
		challenge = m[1].(string)
		m = r.answer("CLOSED", "EOSE")
	}
	if m[0] != "CLOSED" || !strings.HasPrefix(m[2].(string), "auth-required") {
		t.Errorf("not signed in: %v", m)
	}
	for what, filter := range map[string]map[string]any{"by kind": {"kinds": []int{1059}}, "by id": {"ids": []string{toReader.ID, thread.ID}}} {
		if ids, closed := read(filter); len(ids) != 1 || ids[0] != thread.ID {
			t.Errorf("not signed in, %s: %v %s, want only the thread's", what, ids, closed)
		}
	}
	if challenge == "" {
		challenge = r.answer("AUTH")[1].(string)
	}
	r.signIn(reader, challenge)
	if ids, closed := read(own); len(ids) != 1 || ids[0] != toReader.ID {
		t.Errorf("signed in: %v %s", ids, closed)
	}

	// The administrator, with a good token and a bad one.
	token := ""
	for _, good := range []bool{true, false} {
		target := fmt.Sprintf("http://127.0.0.1:%d/management", port)
		body := `{"method":"banpubkey","params":["` + pub(banned) + `","tellingreason"]}`
		key := adminKey
		if !good {
			key = writer
		}
		evt, _ := json.Marshal(signed(t, key, 27235, "", nostr.Tag{"u", target}, nostr.Tag{"method", "POST"}, nostr.Tag{"payload", fmt.Sprintf("%x", sha256.Sum256([]byte(body)))}))
		token = base64.StdEncoding.EncodeToString(evt)
		req, _ := http.NewRequest("POST", target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/nostr+json+rpc")
		req.Header.Set("Authorization", "Nostr "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}

	// Too many connections, and one that goes badly.
	refused := false
	for i := 0; i < 20 && !refused; i++ { // one is counted a moment after it is open
		conn, err := dialFrom("192.0.2.55")
		if refused = err != nil; !refused {
			defer func() { _ = conn.Close() }()
		}
	}
	_ = w.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(1009, "too big"))
	time.Sleep(time.Second)
	stopped = true
	all := relay.stop(t)

	// It does not get far with an address that cannot be parsed.
	broken := run("broken.log", "DB_PASSWORD=dbsecret/word%zz")
	time.Sleep(2 * time.Second)
	all += broken.stop(t)

	lines := strings.Split(all, "\n")
	never := map[string]string{
		"content": "tellingcontent", "name": "Tellingname", "mail address": "telling@mail", "file name": "tellingfile", "search": "tellingsearch", "bucket": "tellingbucket", "project": "tellingproject",
		"reason": "tellingreason", "browser": "Tellingbrowser", "cache password": "cachesecret", "database password": "dbsecret", "token": token[:20],
		"writer's address": "203.0.113.77", "sender's address": "198.51.100.66", "reader's address": "198.51.100.99", "refused address": "192.0.2.55",
		"addresses, shortened": "203.0.113.", "sender's, shortened": "198.51.100.",
		"reader": pub(reader)[:8], "one-time key": pub(once)[:8], "private message": toReader.ID[:8], "thread message": thread.ID[:8], "signer message": named[4].ID[:8],
		"writer": pub(writer)[:9], "administrator": pub(adminKey)[:9], "banned": pub(banned)[:9], "refused event": foreign.ID[:9],
	}
	for _, evt := range named {
		never[fmt.Sprintf("id of kind %d", evt.Kind)] = evt.ID[:9]
	}
	if password != admin.User.Username() && len(password) > 5 {
		never["real password"] = password
	}
	for what, text := range never {
		for _, line := range lines {
			if strings.Contains(strings.ToLower(line), strings.ToLower(text)) {
				t.Errorf("%s in a line: %s", what, line)
				break
			}
		}
	}
	// What must be there, or this test shows nothing.
	for what, text := range map[string]string{
		"the writer, shortened": pub(writer)[:8], "a refused event": foreign.ID[:8], "a refused connection": "192.0.2.0/24",
		"a cache error": "cache address cannot be parsed", "a database error": "database address cannot be parsed", "a bad end": "unexpected close error",
		"the administrator": "Management request from " + pub(adminKey)[:8], "a debug line": `"level":"debug"`,
	} {
		if !strings.Contains(all, text) {
			t.Errorf("not in the log: %s (%s)", what, text)
		}
	}
	if t.Failed() {
		t.Logf("%d lines", len(lines))
	}
}
