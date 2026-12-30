package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// countingTransport shows that a host's own transport is the one in use.
type countingTransport struct{ calls atomic.Int32 }

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.calls.Add(1)

	return http.DefaultTransport.RoundTrip(r)
}

func TestWorkerDoesNotFollowARedirect(t *testing.T) {
	ownPolicy := errors.New("the host's own redirect policy")
	clients := map[string]func() (*http.Client, *countingTransport){
		"default client": func() (*http.Client, *countingTransport) { return nil, nil },
		"host client": func() (*http.Client, *countingTransport) {
			tr := &countingTransport{}

			return &http.Client{Transport: tr}, tr
		},
		"host client with its own CheckRedirect": func() (*http.Client, *countingTransport) {
			tr := &countingTransport{}

			return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return ownPolicy }}, tr
		},
	}
	for name, newClient := range clients {
		for _, code := range []int{301, 302, 303, 307, 308} {
			t.Run(name+" "+strconv.Itoa(code), func(t *testing.T) {
				ctx := context.Background()
				var elsewhere atomic.Int32
				target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
				defer target.Close()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Location", target.URL)
					w.WriteHeader(code)
				}))
				defer srv.Close()

				clock := &fakeClock{t: time.Unix(1757170123, 0)}
				store := NewMemoryStore()
				seed(t, store, clock.Now(), srv.URL, "d1")
				client, tr := newClient()
				hadPolicy := client != nil && client.CheckRedirect != nil
				w := &Worker{Store: store, Client: client, Clock: clock.Now, Jitter: NoJitter, Schedule: Schedule{time.Hour}}

				if _, err := w.RunOnce(ctx, 0); err != nil {
					t.Fatal(err)
				}
				d := mustDelivery(t, store, "d1")
				if got := elsewhere.Load(); got != 0 {
					t.Fatalf("the Location was called %d times; delivery %+v", got, d)
				}
				if d.Status != StatusRetrying || d.LastHTTPStatus != code || !strings.Contains(d.LastError, "redirect") {
					t.Fatalf("first answer %d must be retried and recorded: %+v", code, d)
				}

				clock.Advance(time.Hour)
				if _, err := w.RunOnce(ctx, 0); err != nil {
					t.Fatal(err)
				}
				d = mustDelivery(t, store, "d1")
				if d.Status != StatusDeadLetter || d.Attempts != 2 || d.LastHTTPStatus != code || !strings.Contains(d.LastError, "redirect") {
					t.Fatalf("a receiver that keeps redirecting ends as dead-letter: %+v", d)
				}
				if got := elsewhere.Load(); got != 0 {
					t.Fatalf("the Location was called %d times", got)
				}

				if client == nil {
					return
				}
				if tr.calls.Load() != 2 {
					t.Fatalf("the host's transport carried %d calls, want 2", tr.calls.Load())
				}
				if client.Transport != tr || client.Timeout != 0 || (client.CheckRedirect != nil) != hadPolicy {
					t.Fatalf("the host's client was changed: %+v", client)
				}
				if hadPolicy && !errors.Is(client.CheckRedirect(nil, nil), ownPolicy) {
					t.Fatal("the host's CheckRedirect was replaced")
				}
			})
		}
	}
}

func TestClassifyRetriesEveryRedirect(t *testing.T) {
	want := map[int]Outcome{
		200: OutcomeDelivered, 299: OutcomeDelivered,
		300: OutcomeRetry, 301: OutcomeRetry, 302: OutcomeRetry, 303: OutcomeRetry,
		304: OutcomeRetry, 307: OutcomeRetry, 308: OutcomeRetry, 399: OutcomeRetry,
		400: OutcomeDrop, 404: OutcomeDrop, 428: OutcomeDrop, 430: OutcomeDrop, 499: OutcomeDrop,
		429: OutcomeRetry, 500: OutcomeRetry, 503: OutcomeRetry,
	}
	for status, outcome := range want {
		if got := Classify(status, nil); got != outcome {
			t.Errorf("Classify(%d) = %s, want %s", status, got, outcome)
		}
	}
}
