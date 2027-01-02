package eventbudget

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// A sender who has hung up is not a relay that is slow.
func TestASenderWhoHungUpIsNotOverTime(t *testing.T) {
	r := khatru.NewRelay()
	r.RejectEvent = append(r.RejectEvent, func(context.Context, *nostr.Event) (bool, string) { return false, "" })
	New(8 * time.Second).Apply(r)
	ctx, hangUp := context.WithCancel(context.Background())
	hangUp()
	gone, slow := testutil.ToFloat64(senderGoneTotal), testutil.ToFloat64(exceededTotal.WithLabelValues("reject"))
	refused, msg := false, ""
	for _, h := range r.RejectEvent {
		if refused, msg = h(ctx, &nostr.Event{ID: strings.Repeat("a", 64), Kind: 30078}); refused {
			break
		}
	}
	if !refused || msg != goneMsg {
		t.Errorf("refused=%v %q, want %q", refused, msg, goneMsg)
	}
	if testutil.ToFloat64(senderGoneTotal) != gone+1 || testutil.ToFloat64(exceededTotal.WithLabelValues("reject")) != slow {
		t.Error("counted as slow, or not counted")
	}
}
