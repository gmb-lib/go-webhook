package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gmb-lib/go-platform-kit/propagation"
)

// Dispatcher is the seam a host publishes through. Publish records an event and
// creates one delivery per matching subscription of the event's client; the deliveries
// are sent by a [Worker], not by Publish, so publishing never waits on a receiver.
// Subscribe registers or replaces an endpoint and answers the subscription's id.
//
// [InProcess] implements it over a Store in the same process. A host that later moves
// delivery elsewhere replaces this one implementation with a client of that service;
// its own calls, and every receiver's contract, stay the same.
type Dispatcher interface {
	Publish(ctx context.Context, ev Event) ([]Delivery, error)
	Subscribe(ctx context.Context, sub Subscription) (string, error)
}

// InProcess is the Dispatcher that writes to a Store directly.
type InProcess struct {
	Store Store
	// Clock and NewID are injectable for tests and for hosts with their own schemes;
	// nil means the package defaults.
	Clock Clock
	NewID func() string
}

func (p *InProcess) id() string {
	if p.NewID == nil {
		return NewID()
	}

	return p.NewID()
}

// Publish implements Dispatcher. An event with no matching subscription is still
// stored (a host may add an endpoint later and ask what it missed) and returns an
// empty delivery list, not an error. An event without an ID gets one.
func (p *InProcess) Publish(ctx context.Context, ev Event) ([]Delivery, error) {
	if p.Store == nil {
		return nil, errors.New("webhook: InProcess.Store is nil")
	}
	if ev.ID == "" {
		ev.ID = p.id()
	}
	now := p.Clock.now()
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = now
	}
	if err := p.Store.SaveEvent(ctx, ev); err != nil {
		return nil, fmt.Errorf("webhook: save event: %w", err)
	}
	subs, err := p.Store.Subscriptions(ctx, ev.ClientID)
	if err != nil {
		return nil, fmt.Errorf("webhook: list subscriptions: %w", err)
	}
	var out []Delivery
	for _, s := range subs {
		if !s.Matches(ev.Type) {
			continue
		}
		out = append(out, Delivery{
			ID:             p.id(),
			EventID:        ev.ID,
			SubscriptionID: s.ID,
			Status:         StatusPending,
			NextAttemptAt:  now,
			CreatedAt:      now,
			UpdatedAt:      now,
		})
	}
	if len(out) == 0 {
		return nil, nil
	}
	if err := p.Store.Enqueue(ctx, out); err != nil {
		return nil, fmt.Errorf("webhook: enqueue: %w", err)
	}

	return out, nil
}

// Subscribe implements Dispatcher. A subscription without an ID gets one; the answer
// is the ID it was stored under.
func (p *InProcess) Subscribe(ctx context.Context, sub Subscription) (string, error) {
	if p.Store == nil {
		return "", errors.New("webhook: InProcess.Store is nil")
	}
	if sub.ID == "" {
		sub.ID = p.id()
	}
	if sub.EndpointURL == "" {
		return "", errors.New("webhook: subscription needs an endpoint URL")
	}
	if err := p.Store.SaveSubscription(ctx, sub); err != nil {
		return "", fmt.Errorf("webhook: save subscription: %w", err)
	}

	return sub.ID, nil
}

// Worker sends due deliveries and records what happened to each. Run it in one
// goroutine per process, or in several processes against one Store: [Store.Due]
// claims what it hands out.
type Worker struct {
	Store Store
	// Client sends the requests. Nil means an http.Client with Timeout; a host that
	// needs a proxy, custom TLS or a stricter dialer supplies its own. The Timeout below
	// still applies per attempt through the request context. Redirects are never
	// followed: the worker sends through a copy of the client with its own
	// CheckRedirect and leaves the host's object as it is.
	Client *http.Client
	// Timeout bounds one attempt; a receiver that has not answered by then is retried.
	// Zero means 10 seconds. At most half of [ClaimLease], so that a turn has room for
	// the attempt and for what comes before it.
	Timeout time.Duration
	// Schedule and Jitter shape the retries; nil means the package defaults.
	Schedule Schedule
	Jitter   Jitter
	// Headers names the headers sent; zero fields take [DefaultHeaders].
	Headers Headers
	// UserAgent identifies the sender; empty means "go-webhook/<Version>".
	UserAgent string
	// Clock is the worker's time source; nil means the wall clock.
	Clock Clock
	// MaxBodyDrain caps how much of a receiver's response body is read before the
	// connection is reused; zero means 64 KiB. The body is never interpreted.
	MaxBodyDrain int64
}

// client is the host's client, or the default one, with redirects turned off. A
// followed redirect would take the call to an address nobody registered, and after a
// 301, 302 or 303 as a GET without the event.
func (w *Worker) client() *http.Client {
	c := http.Client{Timeout: w.timeout()}
	if w.Client != nil {
		c = *w.Client // a shallow copy: the host's object is not changed
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base := c.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	c.Transport = noLocation{base}

	return &c
}

// noLocation drops the Location of a redirect answer. The client parses it before it
// asks CheckRedirect, and one it cannot parse turns the answer into an error that no
// longer has the status.
type noLocation struct{ base http.RoundTripper }

func (t noLocation) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Header.Del("Location")
	}

	return resp, err
}

func (w *Worker) timeout() time.Duration {
	if w.Timeout > 0 {
		return w.Timeout
	}

	return 10 * time.Second
}

func (w *Worker) schedule() Schedule {
	if w.Schedule != nil {
		return w.Schedule
	}

	return DefaultSchedule
}

func (w *Worker) userAgent() string {
	if w.UserAgent != "" {
		return w.UserAgent
	}

	return "go-webhook/" + Version
}

func (w *Worker) drain() int64 {
	if w.MaxBodyDrain > 0 {
		return w.MaxBodyDrain
	}

	return 64 << 10
}

// RunOnce claims up to limit due deliveries, sends them and returns how many results
// it recorded. A delivery whose subscription or event the store does not know is set
// aside as dead-letter. Any other failure to read or write the Store leaves that one
// delivery for a later turn; the rest are still sent, and the failures are returned
// joined. A receiver's refusal is not an error — it is recorded on the delivery.
//
// The turn ends early when ctx ends, and when the claim could run out before another
// attempt's time limit does; the error then matches ctx.Err() or [ErrClaimRanOut].
// What was not tried is written back as it was handed out, so it keeps its place and
// is due at once — unless the claim has already run out, when nothing is written.
// A result that is known is recorded even if ctx has ended. Zero limit means 100.
func (w *Worker) RunOnce(ctx context.Context, limit int) (int, error) {
	if w.Store == nil {
		return 0, errors.New("webhook: Worker.Store is nil")
	}
	if w.timeout() > ClaimLease/2 {
		return 0, fmt.Errorf("webhook: Worker.Timeout %s is more than half of ClaimLease %s", w.timeout(), ClaimLease)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if limit <= 0 {
		limit = 100
	}
	// Without its monotonic reading, so that the claim is counted on the wall clock as
	// a store counts it: a monotonic clock stands still while a machine sleeps.
	now := w.Clock.now().Round(0)
	due, err := w.Store.Due(ctx, now, limit)
	if err != nil {
		return 0, fmt.Errorf("webhook: due: %w", err)
	}
	claimEnd := now.Add(ClaimLease)
	recorded := 0
	var failed []error
	var untried []Delivery
	ranOut := false
	for i := range due {
		if ctx.Err() != nil {
			untried = due[i:]

			break
		}
		if !w.roomFor(claimEnd) {
			untried, ranOut = due[i:], true

			break
		}
		err := w.attempt(ctx, &due[i], claimEnd)
		if errors.Is(err, errBrokenOff) {
			untried = due[i+1:]

			break
		}
		if errors.Is(err, errNotSent) {
			if err != errNotSent { //nolint:errorlint // the bare value carries nothing to report
				failed = append(failed, err)
			}
			untried = due[i:]
			if ctx.Err() == nil {
				ranOut = true
				// Its own reads used up a whole turn: it keeps the claim, so that it
				// does not come first again and hold the others back.
				if i == 0 {
					untried = due[1:]
				}
			}

			break
		}
		if err != nil {
			failed = append(failed, err)

			continue
		}
		recorded++
	}
	failed = append(failed, w.handBack(ctx, untried, claimEnd)...)
	if ranOut {
		failed = append(failed, ErrClaimRanOut)
	}

	return recorded, errors.Join(append(failed, ctx.Err())...)
}

// roomFor reports whether an attempt started now would end before the claim does.
func (w *Worker) roomFor(claimEnd time.Time) bool {
	return w.Clock.now().Add(w.timeout()).Before(claimEnd)
}

// storeWriteLimit bounds a write that goes on after the caller's context has ended.
var storeWriteLimit = 5 * time.Second // a variable for the tests

// handBack writes deliveries that were not tried back as they were handed out, which
// ends their claim. Only while the claim holds: after that they may be another
// worker's, and nothing is written.
func (w *Worker) handBack(ctx context.Context, rows []Delivery, claimEnd time.Time) []error {
	left := claimEnd.Sub(w.Clock.now())
	if len(rows) == 0 || left <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(left, storeWriteLimit))
	defer cancel()
	var failed []error
	for _, d := range rows {
		if ctx.Err() != nil || !w.Clock.now().Before(claimEnd) {
			break
		}
		if err := w.Store.Update(ctx, d); err != nil {
			failed = append(failed, fmt.Errorf("webhook: hand back delivery %s: %w", d.ID, err))
		}
	}

	return failed
}

// Run calls RunOnce every interval until ctx ends. Store errors are returned to the
// caller through the errs channel when non-nil, and never stop the loop.
func (w *Worker) Run(ctx context.Context, interval time.Duration, limit int, errs chan<- error) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if _, err := w.RunOnce(ctx, limit); err != nil && errs != nil {
			select {
			case errs <- err:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ErrClaimRanOut is in what [Worker.RunOnce] returns when it left deliveries unsent
// because the claim on them could have run out during an attempt. Seen often, it says
// the Store is slow or the limit is too high for the receivers.
var ErrClaimRanOut = errors.New("webhook: the claim ran out before every delivery was tried")

// Both end a turn without a result for the delivery at hand.
var (
	errNotSent   = errors.New("webhook: not sent")
	errBrokenOff = errors.New("webhook: send broken off")
)

// attempt sends one delivery, claimed until claimEnd, and records the result. Only
// Store failures are errors, besides errNotSent and errBrokenOff.
func (w *Worker) attempt(ctx context.Context, d *Delivery, claimEnd time.Time) error {
	// The reads end while there is still room for the send, so that a turn always
	// keeps the time to write its untried deliveries back.
	reads, stop := context.WithTimeout(ctx, claimEnd.Sub(w.Clock.now())-w.timeout())
	defer stop()
	sub, err := w.Store.Subscription(reads, d.SubscriptionID)
	if errors.Is(err, ErrNotFound) {
		d.setAside("subscription not found", w.Clock.now())

		return w.update(ctx, *d)
	}
	if err != nil {
		return w.readFailed(ctx, claimEnd, fmt.Errorf("webhook: subscription %s: %w", d.SubscriptionID, err))
	}
	ev, err := w.Store.Event(reads, d.EventID)
	if errors.Is(err, ErrNotFound) {
		d.setAside("event not found", w.Clock.now())

		return w.update(ctx, *d)
	}
	if err != nil {
		return w.readFailed(ctx, claimEnd, fmt.Errorf("webhook: event %s: %w", d.EventID, err))
	}
	now := w.Clock.now()

	// A subscription disabled after the event was queued is not sent to: the receiver
	// asked to stop. Recorded as dropped so the host can see it was not lost silently.
	if !sub.Enabled {
		d.Attempt(OutcomeDrop, 0, "subscription disabled", now, w.schedule(), w.Jitter)

		return w.update(ctx, *d)
	}

	// Once the claim has run out another worker may take the delivery, so an attempt
	// is only started when its time limit ends before that.
	if ctx.Err() != nil || !w.roomFor(claimEnd) {
		return errNotSent
	}

	status, errText := w.send(ctx, sub, ev, *d, now)
	var transportErr error
	if status == 0 {
		// A send the caller broke off says nothing about the receiver.
		if ctx.Err() != nil {
			return errBrokenOff
		}
		transportErr = errors.New(errText)
	}
	d.Attempt(Classify(status, transportErr), status, errText, now, w.schedule(), w.Jitter)

	return w.update(ctx, *d)
}

// readFailed says what a failed read before a send means for the turn.
func (w *Worker) readFailed(ctx context.Context, claimEnd time.Time, err error) error {
	if ctx.Err() != nil {
		return errNotSent
	}
	// No room is left for a send: the turn is over, whatever the store answered.
	if !w.roomFor(claimEnd) {
		return fmt.Errorf("%w (%w)", err, errNotSent)
	}

	return err
}

// update records a result. A result that is lost is an event sent again, so the write
// lives as long as the caller's context and storeWriteLimit longer: one under way when
// the context ends is not cut off.
func (w *Worker) update(ctx context.Context, d Delivery) error {
	limit := storeWriteLimit
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(limit):
			cancel()
		case <-wctx.Done():
		}
	})
	defer func() {
		stop()
		cancel()
	}()
	ctx = wctx
	if err := w.Store.Update(ctx, d); err != nil {
		return fmt.Errorf("webhook: update delivery %s: %w", d.ID, err)
	}

	return nil
}

// send performs one HTTP POST. It returns the response status (0 when no response was
// received) and a short description of what went wrong, empty on success.
func (w *Worker) send(ctx context.Context, sub Subscription, ev Event, d Delivery, now time.Time) (int, string) {
	secrets := sub.ActiveSecrets(now)
	if len(secrets) == 0 {
		// Sending unsigned would teach receivers to accept unsigned; refusing is safer.
		return 0, "no active signing secret on the subscription"
	}
	body := []byte(ev.Payload)
	ctx, cancel := context.WithTimeout(ctx, w.timeout())
	defer cancel()
	// The causing act's correlation id rides on the context as well as on the header, so
	// a host-supplied Client whose transport reads the platform's context sees the same
	// thread (an empty id leaves the context as it is).
	ctx = propagation.WithCorrelationID(ctx, ev.CorrelationID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.EndpointURL, bytes.NewReader(body))
	if err != nil {
		return 0, "build request: " + err.Error()
	}
	h := w.Headers.withDefaults()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", w.userAgent())
	req.Header.Set(h.Signature, SignatureHeader(now, body, secrets...))
	req.Header.Set(h.Event, ev.Type)
	req.Header.Set(h.Delivery, d.ID)
	// Every attempt of a delivery carries the same correlation id: a retry continues the
	// thread the causing act started. An event that no request caused carries none.
	if ev.CorrelationID != "" {
		req.Header.Set(propagation.HeaderCorrelationID, ev.CorrelationID)
	}

	resp, err := w.client().Do(req)
	if err != nil {
		if isTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
			return 0, "timeout after " + w.timeout().String()
		}

		return 0, "send: " + err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, w.drain()))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, ""
	}
	// The reason phrase of the status line is the receiver's own text; only the code
	// is taken from it.
	answer := strings.TrimSpace("receiver answered " + strconv.Itoa(resp.StatusCode) + " " + http.StatusText(resp.StatusCode))
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		answer += " (a redirect, not followed)"
	}

	return resp.StatusCode, answer
}
