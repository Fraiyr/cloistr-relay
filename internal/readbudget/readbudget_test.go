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

type addressKey struct{}

// One address at its own limit waits, and nobody else does.
func TestOneAddressCannotTakeAll(t *testing.T) {
	b := &Budget{most: 100 * full, mostOfOne: 4 * full, wait: 50 * time.Millisecond}
	b.Address = func(ctx context.Context) string { a, _ := ctx.Value(addressKey{}).(string); return a }
	as := func(a string) context.Context { return context.WithValue(context.Background(), addressKey{}, a) }
	var shares []*Share
	for {
		s, err := b.Take(as("slow"))
		if errors.Is(err, ErrBusy) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		want := full
		if b.Used()-s.Limit >= 2*full {
			want = small
		}
		if s.Limit != want {
			t.Fatalf("limit %d with %d used, want %d", s.Limit, b.Used()-s.Limit, want)
		}
		shares = append(shares, s)
	}
	if b.Used() != 4*full {
		t.Errorf("one address has %d, want %d", b.Used(), 4*full)
	}
	for _, other := range []string{"other", ""} {
		if s, err := b.Take(as(other)); err != nil || s.Limit != full {
			t.Errorf("%q: %v %v, want a full share", other, s, err)
		}
	}
	shares[0].Release()
	if _, err := b.Take(as("slow")); err != nil {
		t.Errorf("after giving some back: %v", err)
	}
	for _, s := range shares {
		s.Release()
	}
	if n := b.of["slow"]; n != small {
		t.Errorf("%d still counted for the address, want %d", n, small)
	}
}
