package integration_tests

import (
	"context"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestConsumerCloseAllowsImmediateExclusiveTakeover(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/close_takeover")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("close_takeover_prod").
		WithReliableDispatch().
		Build()
	if err != nil {
		t.Fatalf("failed to build producer: %v", err)
	}
	if err := producer.Create(ctx); err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	cons1, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("cons_first").
		WithSubscription("sub_takeover").
		WithSubscriptionType(danube.Exclusive).
		Build()
	if err != nil {
		t.Fatalf("failed to build cons1: %v", err)
	}
	if err := cons1.Subscribe(ctx); err != nil {
		t.Fatalf("failed to subscribe cons1: %v", err)
	}

	// Close cons1 — broker should remove it immediately via CloseConsumer RPC
	cons1.Close()

	cons2, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("cons_second").
		WithSubscription("sub_takeover").
		WithSubscriptionType(danube.Exclusive).
		Build()
	if err != nil {
		t.Fatalf("failed to build cons2: %v", err)
	}
	if err := cons2.Subscribe(ctx); err != nil {
		t.Fatalf("expected immediate takeover after Close(), got subscribe error: %v", err)
	}
	defer cons2.Close()

	msgChan, err := cons2.Receive(ctx)
	if err != nil {
		t.Fatalf("failed to receive on cons2: %v", err)
	}

	time.Sleep(300 * time.Millisecond)
	if _, err := producer.Send(ctx, []byte("after-close"), nil); err != nil {
		t.Fatalf("failed to send message: %v", err)
	}

	msg := receiveOne(t, msgChan, 5*time.Second)
	if got := string(msg.GetPayload()); got != "after-close" {
		t.Fatalf("got %q, want %q", got, "after-close")
	}
	if _, err := cons2.Ack(ctx, msg); err != nil {
		t.Fatalf("failed to ack: %v", err)
	}
}

