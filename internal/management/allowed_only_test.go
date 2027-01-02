package management

import (
	"context"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// The list of allowed pubkeys restricts nobody, whatever is in it, until the switch is
// on. Then only those in it publish, and while it is empty nobody does.
func TestAllowedListOnly(t *testing.T) {
	db := testDB(t)
	freshAccessTables(t, db)
	defer freshAccessTables(t, db)
	for _, only := range []bool{false, true} {
		store := NewStore(db)
		store.AllowedOnly = only
		r := khatru.NewRelay()
		RegisterBanHandlers(r, store, []int{24133})
		taken := func(kind int, pubkey string) bool {
			for _, reject := range r.RejectEvent {
				if refused, _ := reject(context.Background(), &nostr.Event{Kind: kind, PubKey: pubkey}); refused {
					return false
				}
			}
			return true
		}
		check := func(when string, kind int, pubkey string, want bool) {
			t.Helper()
			if got := taken(kind, pubkey); got != want {
				t.Errorf("switch %v, %s: taken=%v, want %v", only, when, got, want)
			}
		}
		check("not read yet", 1, cacheTestPubkey, !only)
		if err := store.RefreshAccess(context.Background()); err != nil {
			t.Fatal(err)
		}
		check("the list is empty", 1, cacheTestPubkey, !only)
		if err := store.AllowPubkey(cacheTestPubkey); err != nil {
			t.Fatal(err)
		}
		check("who is in the list", 1, cacheTestPubkey, true)
		check("who is not", 1, cacheTestPubkey2, !only)
		check("who is not, signing in through a signer", 24133, cacheTestPubkey2, true)
		if err := store.BanPubkey(cacheTestPubkey, "x"); err != nil {
			t.Fatal(err)
		}
		check("in the list, and banned", 1, cacheTestPubkey, false)
		if err := store.UnbanPubkey(cacheTestPubkey); err != nil {
			t.Fatal(err)
		}
		if err := store.RemoveAllowedPubkey(cacheTestPubkey); err != nil {
			t.Fatal(err)
		}
		check("taken off the list", 1, cacheTestPubkey, !only)
	}
}
