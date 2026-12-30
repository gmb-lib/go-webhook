package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// seed stores one subscription "s", one event "e" and the named pending deliveries,
// all due at now; the deliveries are sent in the order of their ids.
func seed(t *testing.T, store *MemoryStore, now time.Time, url string, ids ...string) {
	t.Helper()
	ctx := context.Background()
	err := errors.Join(
		store.SaveSubscription(ctx, Subscription{ID: "s", ClientID: "c", EndpointURL: url, Enabled: true, Secrets: []Secret{{Value: testSecret("k")}}}),
		store.SaveEvent(ctx, Event{ID: "e", ClientID: "c", Type: "t", Payload: []byte(`{}`)}),
	)
	for _, id := range ids {
		err = errors.Join(err, store.Enqueue(ctx, []Delivery{{ID: id, EventID: "e", SubscriptionID: "s", Status: StatusPending, NextAttemptAt: now}}))
	}
	if err != nil {
		t.Fatal(err)
	}
}

// sink records the delivery ids an endpoint was sent, and can act on each call.
type sink struct {
	mu     sync.Mutex
	got    []string
	onCall func(r *http.Request)
}

func (s *sink) ServeHTTP(_ http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.got = append(s.got, r.Header.Get(DefaultHeaders.Delivery))
	s.mu.Unlock()
	if s.onCall != nil {
		s.onCall(r)
	}
}

func (s *sink) ids() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.got...)
}

// faultyStore fails, or acts, on chosen reads and writes of a MemoryStore.
type faultyStore struct {
	*MemoryStore
	subErr, eventErr, updateErr map[string]error
	onEvent, onUpdate           func()
	onSub                       func(id string)
	onWrite                     func(ctx context.Context)
}

func (f *faultyStore) Subscription(ctx context.Context, id string) (Subscription, error) {
	if f.onSub != nil {
		f.onSub(id)
	}
	if err := f.subErr[id]; err != nil {
		return Subscription{}, err
	}

	return f.MemoryStore.Subscription(ctx, id)
}

func (f *faultyStore) Event(ctx context.Context, id string) (Event, error) {
	if f.onEvent != nil {
		f.onEvent()
	}
	if err := f.eventErr[id]; err != nil {
		return Event{}, err
	}

	return f.MemoryStore.Event(ctx, id)
}

func (f *faultyStore) Update(ctx context.Context, d Delivery) error {
	if f.onUpdate != nil {
		f.onUpdate()
	}
	if f.onWrite != nil {
		f.onWrite(ctx)
	}
	// As a database would, unlike MemoryStore: nothing is written on an ended context.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := f.updateErr[d.ID]; err != nil {
		return err
	}

	return f.MemoryStore.Update(ctx, d)
}

func TestUnknownSubscriptionOrEventIsSetAsideAndTheRestAreSent(t *testing.T) {
	cases := map[string]struct {
		event, sub, reason string
	}{
		"unknown subscription": {"e", "gone", "subscription not found"},
		"unknown event":        {"gone", "s", "event not found"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			rcv := &sink{}
			srv := httptest.NewServer(rcv)
			defer srv.Close()
			clock := &fakeClock{t: time.Unix(1757170123, 0)}
			store := NewMemoryStore()
			seed(t, store, clock.Now(), srv.URL, "d2", "d3")
			if err := store.Enqueue(ctx, []Delivery{{ID: "d1", EventID: c.event, SubscriptionID: c.sub, Status: StatusPending, NextAttemptAt: clock.Now()}}); err != nil {
				t.Fatal(err)
			}
			w := &Worker{Store: store, Clock: clock.Now}

			n, err := w.RunOnce(ctx, 0)
			if err != nil || n != 3 {
				t.Fatalf("n=%d err=%v", n, err)
			}
			if got := rcv.ids(); len(got) != 2 || got[0] != "d2" || got[1] != "d3" {
				t.Fatalf("sent %v, want d2 d3", got)
			}
			d := mustDelivery(t, store, "d1")
			if d.Status != StatusDeadLetter || d.LastError != c.reason || d.Attempts != 0 || !d.NextAttemptAt.IsZero() || !d.UpdatedAt.Equal(clock.Now()) {
				t.Fatalf("set aside with its reason: %+v", d)
			}
		})
	}
}

func TestStoreFailureLeavesThatDeliveryDueAndSendsTheRest(t *testing.T) {
	ctx := context.Background()
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	mem := NewMemoryStore()
	seed(t, mem, clock.Now(), srv.URL, "d3", "d4")
	if err := mem.Enqueue(ctx, []Delivery{
		{ID: "d1", EventID: "e", SubscriptionID: "badsub", Status: StatusPending, NextAttemptAt: clock.Now()},
		{ID: "d2", EventID: "badevent", SubscriptionID: "s", Status: StatusPending, NextAttemptAt: clock.Now()},
	}); err != nil {
		t.Fatal(err)
	}
	subDown, eventDown, writeDown := errors.New("sub read down"), errors.New("event read down"), errors.New("write down")
	store := &faultyStore{
		MemoryStore: mem,
		subErr:      map[string]error{"badsub": subDown},
		eventErr:    map[string]error{"badevent": eventDown},
		updateErr:   map[string]error{"d3": writeDown},
	}
	w := &Worker{Store: store, Clock: clock.Now}

	n, err := w.RunOnce(ctx, 0)
	for _, want := range []error{subDown, eventDown, writeDown} {
		if !errors.Is(err, want) {
			t.Errorf("returned error lacks %q: %v", want, err)
		}
	}
	if n != 1 {
		t.Errorf("recorded %d, want 1", n)
	}
	if got := rcv.ids(); len(got) != 2 || got[0] != "d3" || got[1] != "d4" {
		t.Fatalf("sent %v, want d3 d4", got)
	}
	if d := mustDelivery(t, mem, "d4"); d.Status != StatusDelivered {
		t.Fatalf("d4: %+v", d)
	}
	for _, id := range []string{"d1", "d2", "d3"} {
		if d := mustDelivery(t, mem, id); d.Status != StatusPending || d.Attempts != 0 || d.LastError != "" {
			t.Errorf("%s must be left as it was: %+v", id, d)
		}
	}
	due, err := mem.Due(ctx, clock.Now().Add(ClaimLease), 0)
	if err != nil || len(due) != 3 {
		t.Fatalf("all three are due again: %v %+v", err, due)
	}
}

func TestEndedContextStopsTheTurn(t *testing.T) {
	setup := func(t *testing.T) (*sink, *faultyStore, *fakeClock) {
		rcv := &sink{}
		srv := httptest.NewServer(rcv)
		t.Cleanup(srv.Close)
		clock := &fakeClock{t: time.Unix(1757170123, 0)}
		mem := NewMemoryStore()
		seed(t, mem, clock.Now(), srv.URL, "d1", "d2", "d3")

		return rcv, &faultyStore{MemoryStore: mem}, clock
	}

	t.Run("before the turn", func(t *testing.T) {
		rcv, store, clock := setup(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)
		if n != 0 || !errors.Is(err, context.Canceled) || len(rcv.ids()) != 0 {
			t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
		}
		if due, _ := store.Due(context.Background(), clock.Now(), 0); len(due) != 3 {
			t.Fatalf("nothing may be claimed: %d still due", len(due))
		}
	})

	t.Run("between two deliveries", func(t *testing.T) {
		rcv, store, clock := setup(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store.onUpdate = cancel
		n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)
		if n != 1 || !errors.Is(err, context.Canceled) || len(rcv.ids()) != 1 {
			t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
		}
		if due, _ := store.Due(context.Background(), clock.Now(), 0); len(due) != 2 {
			t.Fatalf("the untried ones are due at once: %+v", due)
		}
	})

	t.Run("during the reads", func(t *testing.T) {
		rcv, store, clock := setup(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store.onEvent = cancel
		n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)
		if n != 0 || !errors.Is(err, context.Canceled) || len(rcv.ids()) != 0 {
			t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
		}
		if due, _ := store.Due(context.Background(), clock.Now(), 0); len(due) != 3 {
			t.Fatalf("none was sent, all are due at once: %+v", due)
		}
	})

	t.Run("during a send", func(t *testing.T) {
		rcv, store, clock := setup(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rcv.onCall = func(r *http.Request) {
			cancel()
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}
		n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(ctx, 0)
		if n != 0 || !errors.Is(err, context.Canceled) || len(rcv.ids()) != 1 {
			t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
		}
		if d := mustDelivery(t, store.MemoryStore, "d1"); d.Status != StatusPending || d.Attempts != 0 {
			t.Fatalf("a send the caller broke off is not the receiver's failure: %+v", d)
		}
		if due, _ := store.Due(context.Background(), clock.Now(), 0); len(due) != 2 || due[0].ID != "d2" {
			t.Fatalf("the untried ones are due at once: %+v", due)
		}
	})
}
