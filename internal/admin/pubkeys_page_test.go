package admin

import (
	"net/http/httptest"
	"strings"
	"testing"

	"git.aegis-hq.xyz/coldforge/cloistr-relay/internal/management"
)

// The page says which of the two holds for the list of allowed pubkeys.
func TestPubkeysPageSaysWhatHolds(t *testing.T) {
	for only, want := range map[bool]string{true: "Only these pubkeys can publish", false: "restricts nobody now"} {
		store := management.NewStore(nil)
		store.AllowedOnly = only
		w := httptest.NewRecorder()
		NewHandler(store, nil).handlePubkeysPage(w, httptest.NewRequest("GET", "/pubkeys", nil))
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("switch %v: the page does not say %q (HTTP %d)", only, want, w.Code)
		}
	}
}
