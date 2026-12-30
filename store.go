package webhook

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// ErrNotFound is returned by a Store for an unknown subscription, event or delivery.
var ErrNotFound = errors.New("webhook: not found")

// ClaimLease is how long [Store.Due] holds a delivery for the worker that took it.
// Until it runs out no other call to Due hands the delivery out; a worker that dies
// before recording a result loses the delivery back to the others when it does.
const ClaimLease = 15 * time.Minute

// Store is where subscriptions, events and deliveries live. A host implements it over
// its own database (sql/ carries the table shape); [MemoryStore] is the reference
// implementation and the one tests use. Every method must be safe for concurrent use.
//
// Every method must honour its context. The worker ends the reads before a send
// (Subscription, Event) when there is no longer room for the send within the claim, to
// keep the time to write its untried deliveries back. A store that reads on past the
// deadline cannot be helped: with enough slow failing reads at the front of the queue,
// the deliveries behind them are never reached.
type Store interface {
	// SaveSubscription creates or replaces a subscription by ID.
	SaveSubscription(ctx context.Context, sub Subscription) error
	// Subscription returns one subscription, or ErrNotFound. The worker gives up for
	// good on a delivery whose subscription or event answers ErrNotFound, so answer it
	// only when the record does not exist; any other error is tried again.
	Subscription(ctx context.Context, id string) (Subscription, error)
	// Subscriptions returns every subscription of a client, enabled or not.
	Subscriptions(ctx context.Context, clientID string) ([]Subscription, error)

	// SaveEvent stores an event so its payload can be sent later, and re-sent.
	SaveEvent(ctx context.Context, ev Event) error
	// Event returns one event, or ErrNotFound.
	Event(ctx context.Context, id string) (Event, error)

	// Enqueue stores new deliveries.
	Enqueue(ctx context.Context, deliveries []Delivery) error
	// Due claims and returns up to limit deliveries whose next attempt is at or before
	// now, oldest first, excluding terminal ones. To claim is to move each one's
	// NextAttemptAt to now + [ClaimLease] in the same atomic step as the read, and to
	// return the deliveries as they were before that. [Store.Update] then writes the
	// real next attempt over the claim.
	//
	// A row lock alone is not a claim: it ends with the transaction that read the row,
	// which is before the request is sent, and the next worker reads the row again.
	// Over the tables in sql/ one statement does it, with $1 = now and $2 = limit.
	// MATERIALIZED is needed: a locking subquery joined directly to the UPDATE may be
	// run once for every row, and then claims far more than $2.
	//
	//	WITH was AS MATERIALIZED (
	//	    SELECT * FROM webhook.delivery
	//	     WHERE status IN ('pending', 'retrying') AND next_attempt_at <= $1
	//	     ORDER BY next_attempt_at, id
	//	     LIMIT $2
	//	       FOR UPDATE SKIP LOCKED
	//	), claimed AS (
	//	    UPDATE webhook.delivery AS d
	//	       SET next_attempt_at = $1::timestamptz + interval '15 minutes'
	//	      FROM was
	//	     WHERE d.id = was.id
	//	 RETURNING was.*
	//	)
	//	SELECT * FROM claimed ORDER BY next_attempt_at, id;
	//
	// The worker also calls Update with a delivery it did not try, exactly as Due
	// returned it, to end its claim.
	Due(ctx context.Context, now time.Time, limit int) ([]Delivery, error)
	// Update replaces a delivery by ID.
	Update(ctx context.Context, d Delivery) error
	// ByEvent returns every delivery of an event, so a host can show an integrator
	// what happened to it on each endpoint.
	ByEvent(ctx context.Context, eventID string) ([]Delivery, error)
}

// MemoryStore is a Store in process memory: complete, concurrency-safe, and forgotten
// on restart. For tests, and for hosts whose deliveries may be lost with the process.
type MemoryStore struct {
	mu         sync.Mutex
	subs       map[string]Subscription
	events     map[string]Event
	deliveries map[string]Delivery
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		subs:       map[string]Subscription{},
		events:     map[string]Event{},
		deliveries: map[string]Delivery{},
	}
}

// SaveSubscription implements Store.
func (m *MemoryStore) SaveSubscription(_ context.Context, sub Subscription) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subs[sub.ID] = sub

	return nil
}

// Subscription implements Store.
func (m *MemoryStore) Subscription(_ context.Context, id string) (Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.subs[id]
	if !ok {
		return Subscription{}, ErrNotFound
	}

	return s, nil
}

// Subscriptions implements Store.
func (m *MemoryStore) Subscriptions(_ context.Context, clientID string) ([]Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Subscription
	for _, s := range m.subs {
		if s.ClientID == clientID {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })

	return out, nil
}

// SaveEvent implements Store.
func (m *MemoryStore) SaveEvent(_ context.Context, ev Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events[ev.ID] = ev

	return nil
}

// Event implements Store.
func (m *MemoryStore) Event(_ context.Context, id string) (Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.events[id]
	if !ok {
		return Event{}, ErrNotFound
	}

	return e, nil
}

// Enqueue implements Store.
func (m *MemoryStore) Enqueue(_ context.Context, deliveries []Delivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, d := range deliveries {
		m.deliveries[d.ID] = d
	}

	return nil
}

// Due implements Store.
func (m *MemoryStore) Due(_ context.Context, now time.Time, limit int) ([]Delivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Delivery
	for _, d := range m.deliveries {
		if d.Due(now) {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].NextAttemptAt.Equal(out[j].NextAttemptAt) {
			return out[i].NextAttemptAt.Before(out[j].NextAttemptAt)
		}

		return out[i].ID < out[j].ID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	for _, d := range out {
		d.NextAttemptAt = now.Round(0).Add(ClaimLease) // on the wall clock, as a database counts
		m.deliveries[d.ID] = d
	}

	return out, nil
}

// Update implements Store.
func (m *MemoryStore) Update(_ context.Context, d Delivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.deliveries[d.ID]; !ok {
		return ErrNotFound
	}
	m.deliveries[d.ID] = d

	return nil
}

// ByEvent implements Store.
func (m *MemoryStore) ByEvent(_ context.Context, eventID string) ([]Delivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Delivery
	for _, d := range m.deliveries {
		if d.EventID == eventID {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })

	return out, nil
}
