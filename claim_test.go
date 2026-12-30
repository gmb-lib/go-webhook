package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// claimedStore reports each Due that has returned.
type claimedStore struct {
	*MemoryStore
	claimed chan struct{}
}

func (s *claimedStore) Due(ctx context.Context, now time.Time, limit int) ([]Delivery, error) {
	due, err := s.MemoryStore.Due(ctx, now, limit)
	s.claimed <- struct{}{}

	return due, err
}

func TestTwoWorkersSendEachDeliveryOnce(t *testing.T) {
	ctx := context.Background()
	both := make(chan struct{})
	rcv := &sink{onCall: func(*http.Request) { <-both }} // nothing is answered before both have read
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	var ids []string
	for i := range 50 {
		ids = append(ids, fmt.Sprintf("d%02d", i))
	}
	store := &claimedStore{MemoryStore: NewMemoryStore(), claimed: make(chan struct{}, 2)}
	seed(t, store.MemoryStore, clock.Now(), srv.URL, ids...)

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if _, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0); err != nil {
				t.Error(err)
			}
		})
	}
	<-store.claimed
	<-store.claimed
	close(both)
	wg.Wait()

	seen := map[string]int{}
	for _, id := range rcv.ids() {
		seen[id]++
	}
	if len(rcv.ids()) != len(ids) || len(seen) != len(ids) {
		t.Fatalf("%d calls for %d distinct of %d deliveries", len(rcv.ids()), len(seen), len(ids))
	}
}

// A worker that reads deliveries and dies before Update holds them until the claim
// runs out, and no longer.
func TestClaimRunsOut(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1757170123, 0)
	m := NewMemoryStore()
	seed(t, m, now, "https://receiver.example", "d1", "d2")

	first, err := m.Due(ctx, now, 1)
	if err != nil || len(first) != 1 || first[0].ID != "d1" || !first[0].NextAttemptAt.Equal(now) || first[0].Status != StatusPending {
		t.Fatalf("handed out as it was: %v %+v", err, first)
	}
	if d := mustDelivery(t, m, "d1"); d.Status != StatusPending || !d.NextAttemptAt.Equal(now.Add(ClaimLease)) {
		t.Fatalf("claimed in the store: %+v", d)
	}
	if d := mustDelivery(t, m, "d2"); !d.NextAttemptAt.Equal(now) {
		t.Fatalf("a delivery beyond the limit is not claimed: %+v", d)
	}
	if other, _ := m.Due(ctx, now, 0); len(other) != 1 || other[0].ID != "d2" {
		t.Fatalf("another worker gets only the rest: %+v", other)
	}
	if early, _ := m.Due(ctx, now.Add(ClaimLease-time.Nanosecond), 0); len(early) != 0 {
		t.Fatalf("due before the claim ran out: %+v", early)
	}
	if again, _ := m.Due(ctx, now.Add(ClaimLease), 0); len(again) != 2 {
		t.Fatalf("due again when the claim runs out: %+v", again)
	}
}

func TestWorkerDoesNotSendWhatItsClaimNoLongerCovers(t *testing.T) {
	const timeout = time.Minute
	cases := map[string]struct {
		spent time.Duration // by the first delivery of the turn
		sent  int
	}{
		"room for one more attempt": {ClaimLease - timeout - time.Nanosecond, 3},
		"an attempt would reach it": {ClaimLease - timeout, 1},
		"the claim has run out":     {ClaimLease + time.Second, 1},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			clock := &fakeClock{t: time.Unix(1757170123, 0)}
			var once sync.Once
			rcv := &sink{onCall: func(*http.Request) { once.Do(func() { clock.Advance(c.spent) }) }}
			srv := httptest.NewServer(rcv)
			defer srv.Close()
			store := NewMemoryStore()
			seed(t, store, clock.Now(), srv.URL, "d1", "d2", "d3")
			w := &Worker{Store: store, Clock: clock.Now, Timeout: timeout}

			n, err := w.RunOnce(ctx, 0)
			if errors.Is(err, ErrClaimRanOut) != (c.sent < 3) || (c.sent == 3 && err != nil) || n != c.sent || len(rcv.ids()) != c.sent {
				t.Fatalf("n=%d err=%v sent=%v, want %d", n, err, rcv.ids(), c.sent)
			}
			if c.sent == 3 {
				return
			}
			if d := mustDelivery(t, store, "d2"); d.Status != StatusPending || d.Attempts != 0 {
				t.Fatalf("not sent, not recorded: %+v", d)
			}
			clock.Advance(ClaimLease)
			if n, err := w.RunOnce(ctx, 0); err != nil || n != 2 || len(rcv.ids()) != 3 {
				t.Fatalf("the next turn sends the rest: n=%d err=%v sent=%v", n, err, rcv.ids())
			}
		})
	}
}

// Time the store takes before the send counts against the claim too.
func TestWorkerChecksTheClaimAfterItsReads(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	mem := NewMemoryStore()
	seed(t, mem, clock.Now(), srv.URL, "d1")
	store := &faultyStore{MemoryStore: mem, onEvent: func() { clock.Advance(ClaimLease) }}

	n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)
	if n != 0 || !errors.Is(err, ErrClaimRanOut) || len(rcv.ids()) != 0 {
		t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
	}
}
