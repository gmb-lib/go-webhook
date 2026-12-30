package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

var errReadDown = errors.New("read down")

// slowStore fails one of the reads for the deliveries named "slow" after a time on the
// fake clock. It honours its context: a read that would pass the deadline ends there.
type slowStore struct {
	*MemoryStore
	clock *fakeClock
	took  time.Duration
}

func (s *slowStore) fail(ctx context.Context) error {
	if end, ok := ctx.Deadline(); ok {
		if left := time.Until(end).Round(time.Second); left < s.took {
			s.clock.Advance(max(left, 0))

			return context.DeadlineExceeded
		}
	}
	s.clock.Advance(s.took)

	return errReadDown
}

func (s *slowStore) Subscription(ctx context.Context, id string) (Subscription, error) {
	if id == "slow" {
		return Subscription{}, s.fail(ctx)
	}

	return s.MemoryStore.Subscription(ctx, id)
}

func (s *slowStore) Event(ctx context.Context, id string) (Event, error) {
	if id == "slow" {
		return Event{}, s.fail(ctx)
	}

	return s.MemoryStore.Event(ctx, id)
}

func TestSlowFailingReadsDoNotStarveAHealthyDelivery(t *testing.T) {
	reads := map[string]Delivery{
		"subscription": {EventID: "e", SubscriptionID: "slow"},
		"event":        {EventID: "slow", SubscriptionID: "s"},
	}
	for read, bad := range reads {
		for _, took := range []time.Duration{5 * time.Second, 12 * time.Second, 30 * time.Second, time.Minute} {
			for _, failing := range []int{40, 99} {
				t.Run(fmt.Sprintf("%s read %s, %d failing", read, took, failing), func(t *testing.T) {
					ctx := context.Background()
					rcv := &sink{}
					srv := httptest.NewServer(rcv)
					defer srv.Close()
					clock := &fakeClock{t: time.Unix(1757170123, 0)}
					mem := NewMemoryStore()
					seed(t, mem, clock.Now(), srv.URL, "zz-healthy")
					for i := range failing {
						d := bad
						d.ID, d.Status, d.NextAttemptAt = fmt.Sprintf("bad%02d", i), StatusPending, clock.Now()
						if err := mem.Enqueue(ctx, []Delivery{d}); err != nil {
							t.Fatal(err)
						}
					}
					w := &Worker{Store: &slowStore{MemoryStore: mem, clock: clock, took: took}, Clock: clock.Now}

					// The turns it takes to read every failing one once, and two to spare.
					turns := int(time.Duration(failing)*took/(ClaimLease-time.Minute)) + 2
					for range turns {
						_, _ = w.RunOnce(ctx, 100)
						if len(rcv.ids()) > 0 {
							break
						}
					}
					if got := rcv.ids(); len(got) != 1 || got[0] != "zz-healthy" {
						t.Fatalf("after %d turns sent %v", turns, got)
					}
				})
			}
		}
	}
}

// A read is cut while there is still time to write the untried deliveries back.
func TestAReadEndsBeforeTheClaimHasNoRoomLeft(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	start := clock.Now()
	mem := NewMemoryStore()
	seed(t, mem, start, "http://receiver.invalid", "d2")
	if err := mem.Enqueue(ctx, []Delivery{{ID: "d1", EventID: "e", SubscriptionID: "slow", Status: StatusPending, NextAttemptAt: start}}); err != nil {
		t.Fatal(err)
	}
	w := &Worker{Store: &slowStore{MemoryStore: mem, clock: clock, took: time.Hour}, Clock: clock.Now, Timeout: time.Minute}

	n, err := w.RunOnce(ctx, 0)
	if n != 0 || !errors.Is(err, ErrClaimRanOut) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if spent := clock.Now().Sub(start); spent != ClaimLease-time.Minute {
		t.Fatalf("the read had %s", spent)
	}
	if d := mustDelivery(t, mem, "d2"); !d.NextAttemptAt.Equal(start) {
		t.Fatalf("d2 is written back: %+v", d)
	}
	// It had the whole turn, so it does not come first again.
	if d := mustDelivery(t, mem, "d1"); !d.NextAttemptAt.Equal(start.Add(ClaimLease)) {
		t.Fatalf("d1 keeps its claim: %+v", d)
	}
}

// A read cut short part way through a turn has not had a fair one: the delivery keeps
// its place and comes first in the next.
func TestAReadCutLateInATurnKeepsThePlace(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	start := clock.Now()
	mem := NewMemoryStore()
	seed(t, mem, start, "http://receiver.invalid")
	for _, id := range []string{"d1", "d2"} {
		if err := mem.Enqueue(ctx, []Delivery{{ID: id, EventID: "e", SubscriptionID: "slow", Status: StatusPending, NextAttemptAt: start}}); err != nil {
			t.Fatal(err)
		}
	}
	w := &Worker{Store: &slowStore{MemoryStore: mem, clock: clock, took: 10 * time.Minute}, Clock: clock.Now}

	if _, err := w.RunOnce(ctx, 0); !errors.Is(err, ErrClaimRanOut) {
		t.Fatal(err)
	}
	if d := mustDelivery(t, mem, "d1"); !d.NextAttemptAt.Equal(start.Add(ClaimLease)) {
		t.Fatalf("d1 was read in full: %+v", d)
	}
	if d := mustDelivery(t, mem, "d2"); !d.NextAttemptAt.Equal(start) {
		t.Fatalf("d2 was cut short and keeps its place: %+v", d)
	}
}

func shortStoreWriteLimit(t *testing.T, d time.Duration) {
	t.Helper()
	old := storeWriteLimit
	storeWriteLimit = d
	t.Cleanup(func() { storeWriteLimit = old })
}

func TestTheResultWriteIsBoundOnlyOnceTheContextHasEnded(t *testing.T) {
	const limit = 100 * time.Millisecond
	// run sends one delivery; write stands for the time the store takes to record it.
	run := func(t *testing.T, write func(wctx context.Context, cancel context.CancelFunc)) (Delivery, time.Duration, error) {
		t.Helper()
		shortStoreWriteLimit(t, limit)
		rcv := &sink{}
		srv := httptest.NewServer(rcv)
		t.Cleanup(srv.Close)
		clock := &fakeClock{t: time.Unix(1757170123, 0)}
		mem := NewMemoryStore()
		seed(t, mem, clock.Now(), srv.URL, "d1")
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		var took time.Duration
		store := &faultyStore{MemoryStore: mem, onWrite: func(wctx context.Context) {
			began := time.Now()
			write(wctx, cancel)
			took = time.Since(began)
		}}
		_, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)

		return mustDelivery(t, mem, "d1"), took, err
	}
	takes := func(wctx context.Context, d time.Duration) {
		select {
		case <-wctx.Done():
		case <-time.After(d):
		}
	}

	t.Run("while the context lives there is no limit of the worker's own", func(t *testing.T) {
		d, _, err := run(t, func(wctx context.Context, _ context.CancelFunc) { takes(wctx, 3*limit) })
		if err != nil || d.Status != StatusDelivered {
			t.Fatalf("err=%v %+v", err, d)
		}
	})
	t.Run("a write under way when the context ends is finished", func(t *testing.T) {
		d, _, err := run(t, func(wctx context.Context, cancel context.CancelFunc) {
			cancel()
			takes(wctx, limit/4)
		})
		if !errors.Is(err, context.Canceled) || d.Status != StatusDelivered {
			t.Fatalf("err=%v %+v", err, d)
		}
	})
	t.Run("and ends by the limit if the store does not answer", func(t *testing.T) {
		d, took, err := run(t, func(wctx context.Context, cancel context.CancelFunc) {
			cancel()
			takes(wctx, 50*limit)
		})
		if err == nil || d.Status != StatusPending || took < limit/2 || took > 20*limit {
			t.Fatalf("took %s err=%v %+v", took, err, d)
		}
	})
}
