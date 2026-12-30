package webhook

import (
	"context"
	"testing"
)

func TestSubscribeAnswersTheSubscriptionID(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	var disp Dispatcher = &InProcess{Store: store, NewID: func() string { return "made" }}

	id, err := disp.Subscribe(ctx, Subscription{ClientID: "c", EndpointURL: "https://a/1"})
	if err != nil || id != "made" {
		t.Fatalf("id=%q err=%v", id, err)
	}
	if sub, err := store.Subscription(ctx, id); err != nil || sub.EndpointURL != "https://a/1" {
		t.Fatalf("stored under the answered id: %v %+v", err, sub)
	}
	id, err = disp.Subscribe(ctx, Subscription{ID: "mine", ClientID: "c", EndpointURL: "https://a/2"})
	if err != nil || id != "mine" {
		t.Fatalf("id=%q err=%v", id, err)
	}
	id, err = disp.Subscribe(ctx, Subscription{ClientID: "c"})
	if err == nil || id != "" {
		t.Fatalf("a refused subscription answers no id: %q %v", id, err)
	}
	if subs, _ := store.Subscriptions(ctx, "c"); len(subs) != 2 {
		t.Fatalf("a refused subscription is not stored: %+v", subs)
	}
}
