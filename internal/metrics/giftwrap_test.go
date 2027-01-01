package metrics

import (
	"context"
	"testing"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/prometheus/client_golang/prometheus"
)

// No figure that counts events moves when a gift wrap comes: its time could be
// read from there.
func TestGiftWrapsAreInNoCount(t *testing.T) {
	r := khatru.NewRelay()
	RegisterRelayMetrics(r)
	pass := func(kind int) {
		evt := &nostr.Event{Kind: kind}
		for _, h := range r.RejectEvent {
			h(context.Background(), evt)
		}
		for _, h := range r.OnEventSaved {
			h(context.Background(), evt)
		}
	}
	sum := func() (n float64) {
		families, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range families {
			for _, m := range f.GetMetric() {
				if len(f.GetName()) < 12 || f.GetName()[:12] != "nostr_relay_" {
					continue
				}
				n += m.GetCounter().GetValue() + float64(m.GetHistogram().GetSampleCount())
			}
		}
		return n
	}
	start := sum()
	pass(1059)
	if got := sum(); got != start {
		t.Errorf("a gift wrap moved the counts by %v", got-start)
	}
	pass(1)
	if got := sum(); got <= start {
		t.Error("a note moved no count, so this test shows nothing")
	}
}
