package webhook

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSlowStoreFailuresDoNotHoldAHealthyDeliveryBack(t *testing.T) {
	ctx := context.Background()
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	mem := NewMemoryStore()
	seed(t, mem, clock.Now(), srv.URL, "healthy")
	down := errors.New("read down")
	for i := range 99 {
		id := "bad" + string(rune('A'+i/26)) + string(rune('A'+i%26))
		if err := mem.Enqueue(ctx, []Delivery{{ID: id, EventID: "e", SubscriptionID: "slow", Status: StatusPending, NextAttemptAt: clock.Now()}}); err != nil {
			t.Fatal(err)
		}
	}
	store := &faultyStore{MemoryStore: mem, subErr: map[string]error{"slow": down}, onSub: func(id string) {
		if id == "slow" {
			clock.Advance(10 * time.Second)
		}
	}}
	w := &Worker{Store: store, Clock: clock.Now}

	if _, err := w.RunOnce(ctx, 0); !errors.Is(err, ErrClaimRanOut) || !errors.Is(err, down) {
		t.Fatalf("a turn its claim ended says so, with the failures: %v", err)
	}
	if _, err := w.RunOnce(ctx, 0); err != nil && !errors.Is(err, down) {
		t.Fatal(err)
	}
	if got := rcv.ids(); len(got) != 1 || got[0] != "healthy" {
		t.Fatalf("the next turn sends the healthy one: %v", got)
	}
}

// One whose own reads use up the turn must not come first again in the next.
func TestADeliveryWithVerySlowReadsDoesNotKeepItsPlace(t *testing.T) {
	ctx := context.Background()
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	mem := NewMemoryStore()
	seed(t, mem, clock.Now(), srv.URL, "zz-healthy")
	if err := errors.Join(
		mem.SaveSubscription(ctx, Subscription{ID: "slow", ClientID: "c", EndpointURL: srv.URL, Enabled: true, Secrets: []Secret{{Value: testSecret("k")}}}),
		mem.Enqueue(ctx, []Delivery{{ID: "aa-slow", EventID: "e", SubscriptionID: "slow", Status: StatusPending, NextAttemptAt: clock.Now()}}),
	); err != nil {
		t.Fatal(err)
	}
	store := &faultyStore{MemoryStore: mem, onSub: func(id string) {
		if id == "slow" {
			clock.Advance(ClaimLease - time.Second)
		}
	}}
	w := &Worker{Store: store, Clock: clock.Now}

	_, _ = w.RunOnce(ctx, 0)
	_, _ = w.RunOnce(ctx, 0)
	if got := rcv.ids(); len(got) != 1 || got[0] != "zz-healthy" {
		t.Fatalf("sent %v, want zz-healthy", got)
	}
}

func TestWriteBackOfUntriedDeliveries(t *testing.T) {
	const timeout = time.Minute
	setup := func(t *testing.T, spent time.Duration) (*faultyStore, *fakeClock, *Worker, *int) {
		clock := &fakeClock{t: time.Unix(1757170123, 0)}
		rcv := &sink{onCall: func(*http.Request) { clock.Advance(spent) }}
		srv := httptest.NewServer(rcv)
		t.Cleanup(srv.Close)
		mem := NewMemoryStore()
		seed(t, mem, clock.Now(), srv.URL, "d1", "d2", "d3")
		writes := new(int)
		store := &faultyStore{MemoryStore: mem, onUpdate: func() { *writes++ }}

		return store, clock, &Worker{Store: store, Clock: clock.Now, Timeout: timeout}, writes
	}
	start := time.Unix(1757170123, 0)

	t.Run("while the claim holds they keep their place", func(t *testing.T) {
		store, _, w, writes := setup(t, ClaimLease-timeout)
		if _, err := w.RunOnce(context.Background(), 0); !errors.Is(err, ErrClaimRanOut) {
			t.Fatal(err)
		}
		for _, id := range []string{"d2", "d3"} {
			if d := mustDelivery(t, store.MemoryStore, id); !d.NextAttemptAt.Equal(start) || d.Status != StatusPending || d.Attempts != 0 {
				t.Fatalf("%s as handed out: %+v", id, d)
			}
		}
		if *writes != 3 {
			t.Fatalf("%d writes, want the result and two write-backs", *writes)
		}
	})

	t.Run("nothing is written back once the claim has run out", func(t *testing.T) {
		store, _, w, writes := setup(t, ClaimLease)
		if _, err := w.RunOnce(context.Background(), 0); !errors.Is(err, ErrClaimRanOut) {
			t.Fatal(err)
		}
		if *writes != 1 {
			t.Fatalf("%d writes, want only the result", *writes)
		}
		if d := mustDelivery(t, store.MemoryStore, "d2"); !d.NextAttemptAt.Equal(start.Add(ClaimLease)) {
			t.Fatalf("written late: %+v", d)
		}
	})

	t.Run("it stops when the claim runs out on the way", func(t *testing.T) {
		store, clock, w, writes := setup(t, ClaimLease-timeout)
		store.onUpdate = func() {
			*writes++
			if *writes == 2 {
				clock.Advance(timeout)
			}
		}
		_, _ = w.RunOnce(context.Background(), 0)
		if *writes != 2 {
			t.Fatalf("%d writes, want the result and one write-back", *writes)
		}
	})

	t.Run("a write-back that fails is reported and does no harm", func(t *testing.T) {
		store, _, w, _ := setup(t, ClaimLease-timeout)
		writeDown := errors.New("write down")
		store.updateErr = map[string]error{"d2": writeDown}
		n, err := w.RunOnce(context.Background(), 0)
		if n != 1 || !errors.Is(err, writeDown) || !errors.Is(err, ErrClaimRanOut) {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if d := mustDelivery(t, store.MemoryStore, "d2"); !d.NextAttemptAt.Equal(start.Add(ClaimLease)) || d.Status != StatusPending {
			t.Fatalf("d2 waits for its claim to run out: %+v", d)
		}
		if d := mustDelivery(t, store.MemoryStore, "d3"); !d.NextAttemptAt.Equal(start) {
			t.Fatalf("d3 is still handed back: %+v", d)
		}
	})
}

// The receiver answered, then the caller's context ended: the answer is not thrown away.
func TestAResultIsRecordedAfterTheContextEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	mem := NewMemoryStore()
	seed(t, mem, clock.Now(), srv.URL, "d1")
	store := &faultyStore{MemoryStore: mem}
	client := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(r)
		cancel()

		return resp, err
	})}

	n, err := (&Worker{Store: store, Client: client, Clock: clock.Now}).RunOnce(ctx, 0)
	if n != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if d := mustDelivery(t, mem, "d1"); d.Status != StatusDelivered {
		t.Fatalf("the answer was lost: %+v", d)
	}
}

func TestTimeoutMayTakeAtMostHalfTheClaim(t *testing.T) {
	ctx := context.Background()
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	store := NewMemoryStore()
	now := time.Unix(1757170123, 0)
	seed(t, store, now, srv.URL, "d1")
	clock := &fakeClock{t: now}

	if _, err := (&Worker{Store: store, Clock: clock.Now, Timeout: ClaimLease/2 + time.Nanosecond}).RunOnce(ctx, 0); err == nil || len(rcv.ids()) != 0 {
		t.Fatalf("err=%v sent=%v", err, rcv.ids())
	}
	if n, err := (&Worker{Store: store, Clock: clock.Now, Timeout: ClaimLease / 2}).RunOnce(ctx, 0); n != 1 || err != nil {
		t.Fatalf("half the claim is allowed: n=%d err=%v", n, err)
	}
}

// dueStore records the instant Due was given, and can take its time.
type dueStore struct {
	*MemoryStore
	given time.Time
	took  func()
}

func (s *dueStore) Due(ctx context.Context, now time.Time, limit int) ([]Delivery, error) {
	s.given = now
	due, err := s.MemoryStore.Due(ctx, now, limit)
	if s.took != nil {
		s.took()
	}

	return due, err
}

// A monotonic reading stands still while a machine sleeps and a store's clock does
// not, so the claim is counted on the wall clock alone.
func TestTheClaimIsCountedOnTheWallClock(t *testing.T) {
	store := &dueStore{MemoryStore: NewMemoryStore()}
	if _, err := (&Worker{Store: store}).RunOnce(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if store.given.IsZero() || store.given != store.given.Round(0) {
		t.Fatalf("Due was given a monotonic reading: %v", store.given)
	}
}

func TestASlowDueShortensWhatIsLeftOfTheClaim(t *testing.T) {
	rcv := &sink{}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	store := &dueStore{MemoryStore: NewMemoryStore(), took: func() { clock.Advance(ClaimLease - time.Second) }}
	seed(t, store.MemoryStore, clock.Now(), srv.URL, "d1")

	n, err := (&Worker{Store: store, Clock: clock.Now}).RunOnce(context.Background(), 0)
	if n != 0 || !errors.Is(err, ErrClaimRanOut) || len(rcv.ids()) != 0 {
		t.Fatalf("n=%d err=%v sent=%v", n, err, rcv.ids())
	}
}

// rawReceiver answers every call with exactly these bytes.
func rawReceiver(t *testing.T, answer string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)

			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buf.WriteString(answer)
		_ = buf.Flush()
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func sendOnce(t *testing.T, url string, client *http.Client) Delivery {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1757170123, 0)}
	store := NewMemoryStore()
	seed(t, store, clock.Now(), url, "d1")
	if _, err := (&Worker{Store: store, Client: client, Clock: clock.Now}).RunOnce(context.Background(), 0); err != nil {
		t.Fatal(err)
	}

	return mustDelivery(t, store, "d1")
}

func TestTheReceiversStatusLineIsNotRecorded(t *testing.T) {
	junk := "\x00\xff\x1b[31m" + strings.Repeat("A", 100_000)
	for line, want := range map[string]string{
		"500 " + junk: "receiver answered 500 Internal Server Error",
		"404 " + junk: "receiver answered 404 Not Found",
		"302 " + junk: "receiver answered 302 Found (a redirect, not followed)",
		"599 " + junk: "receiver answered 599",
	} {
		d := sendOnce(t, rawReceiver(t, "HTTP/1.1 "+line+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), nil)
		if d.LastError != want {
			t.Errorf("LastError %.80q, want %q", d.LastError, want)
		}
	}
}

func TestOutsideTextInLastErrorIsCleanedAndCapped(t *testing.T) {
	junk := "quoted: \x00\xff\x1b[31m\r\n\u202e" + strings.Repeat("\u0101", 5000)
	client := &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return nil, errors.New(junk) })}
	direct := Delivery{}
	direct.Attempt(OutcomeRetry, 0, junk, time.Unix(1, 0), DefaultSchedule, NoJitter)

	for name, got := range map[string]string{
		"transport error": sendOnce(t, "http://receiver.invalid", client).LastError,
		"Attempt":         direct.LastError,
	} {
		if len(got) > 512 || len(got) < 500 || !utf8.ValidString(got) || !strings.Contains(got, "quoted: ") {
			t.Errorf("%s: %d bytes: %.80q", name, len(got), got)
		}
		if strings.ContainsFunc(got, func(r rune) bool { return !unicode.IsPrint(r) }) {
			t.Errorf("%s holds control characters: %.80q", name, got)
		}
	}
}

func TestARedirectWithAnUnreadableLocationKeepsItsStatus(t *testing.T) {
	for _, code := range []string{"301 Moved Permanently", "302 Found", "307 Temporary Redirect", "308 Permanent Redirect"} {
		for _, location := range []string{"http://[::1", "%zz"} {
			d := sendOnce(t, rawReceiver(t, "HTTP/1.1 "+code+"\r\nLocation: "+location+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), nil)
			if d.LastError != "receiver answered "+code+" (a redirect, not followed)" || d.LastHTTPStatus == 0 {
				t.Errorf("%s %q: status %d, %q", code, location, d.LastHTTPStatus, d.LastError)
			}
		}
	}
}
