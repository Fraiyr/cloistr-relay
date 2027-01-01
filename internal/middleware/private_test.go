package middleware

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/logging"
)

// A private message leaves no line when it is refused for lack of a login, as
// each one is at first, nor when it is saved; refused for another reason it is
// not named. Other events are named as before.
func TestPrivateMessagesLeaveNoTrace(t *testing.T) {
	out, err := os.Create(filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	stdout := os.Stdout
	os.Stdout = out // taken by the default logger, which nothing here has used yet
	logging.Init(&logging.Config{Level: "debug", UseJSON: true, Component: "test"})
	os.Stdout = stdout
	log.SetOutput(out)
	defer log.SetOutput(os.Stderr)

	refuse := "auth-required: log in"
	r := khatru.NewRelay()
	r.RejectEvent = append(r.RejectEvent, func(context.Context, *nostr.Event) (bool, string) { return refuse != "", refuse })
	RegisterObservability(r)
	read := 0
	pass := func(kind int) string {
		evt := &nostr.Event{Kind: kind, ID: strings.Repeat("ab", 32), PubKey: strings.Repeat("cd", 32)}
		for _, h := range r.RejectEvent {
			h(context.Background(), evt)
		}
		if refuse == "" {
			for _, h := range r.OnEventSaved {
				h(context.Background(), evt)
			}
		}
		all, err := os.ReadFile(out.Name())
		if err != nil {
			t.Fatal(err)
		}
		fresh := string(all[read:])
		read = len(all)
		return fresh
	}
	named := func(s string) bool { return strings.Contains(s, "abab") || strings.Contains(s, "cdcd") }

	if s := pass(1); !named(s) {
		t.Fatalf("nothing logged for a note, so this test shows nothing: %q", s)
	}
	if s := pass(1059); strings.Contains(s, "rejected") || named(s) {
		t.Errorf("refused at first: %s", s)
	}
	refuse = "blocked: no"
	if s := pass(1059); !strings.Contains(s, "rejected") || named(s) {
		t.Errorf("refused for another reason: %s", s)
	}
	refuse = ""
	if s := pass(1059); strings.Contains(s, "event saved") || named(s) {
		t.Errorf("saved: %s", s)
	}
}
