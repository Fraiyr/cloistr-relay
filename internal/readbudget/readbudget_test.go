package readbudget

import (
	"context"
	"errors"
	"testing"
	"time"
)

func take(t *testing.T, b *Budget) *Share {
	t.Helper()
	s, err := b.Take(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSharesShrinkThenWait(t *testing.T) {
	b := &Budget{most: 4 * full, wait: 5 * time.Second}
	first, second := take(t, b), take(t, b)
	if first.Limit != full || second.Limit != full {
		t.Errorf("limits %d and %d below half, want %d", first.Limit, second.Limit, full)
	}
	n := 0
	for b.Used() < b.most {
		if s := take(t, b); s.Limit != small {
			t.Fatalf("limit %d from half on, want %d", s.Limit, small)
		}
		n++
	}
	if n != 2*full/small {
		t.Errorf("%d small reads fit, want %d", n, 2*full/small)
	}

	got := make(chan *Share)
	go func() {
		s, _ := b.Take(context.Background())
		got <- s
	}()
	select {
	case <-got:
		t.Fatal("a read got memory beyond the limit")
	case <-time.After(100 * time.Millisecond):
	}
	first.Release()
	first.Release()
	select {
	case s := <-got:
		if s == nil {
			t.Fatal("the waiting read failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting after memory came free")
	}
	if want := b.most - full + small; b.Used() != want {
		t.Errorf("%d used, want %d", b.Used(), want)
	}
}

func TestAWaitEnds(t *testing.T) {
	b := &Budget{most: 1, wait: 50 * time.Millisecond}
	s := take(t, b)
	if _, err := b.Take(context.Background()); !errors.Is(err, ErrBusy) {
		t.Errorf("after the time: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.wait = time.Hour
	if _, err := b.Take(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("after the client left: %v", err)
	}
	b.TakeNow().Release() // does not wait
	s.Set(5 * full)
	s.Set(10)
	if b.Used() != 10 {
		t.Errorf("%d used, want 10", b.Used())
	}
}
