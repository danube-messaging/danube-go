package integration_tests

import (
	"context"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestDeliveryCountIncrementsOnRedelivery(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/delivery_count")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("delivery_count_prod").
		WithReliableDispatch().
		Build()
	if err != nil {
		t.Fatalf("failed to build producer: %v", err)
	}
	if err := producer.Create(ctx); err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	consumer, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("delivery_count_cons").
		WithSubscription("delivery_count_sub").
		WithSubscriptionType(danube.Exclusive).
		Build()
	if err != nil {
		t.Fatalf("failed to build consumer: %v", err)
	}
	if err := consumer.Subscribe(ctx); err != nil {
		t.Fatalf("failed to subscribe: %v", err)
	}
	defer consumer.Close()

	msgChan, err := consumer.Receive(ctx)
	if err != nil {
		t.Fatalf("failed to receive: %v", err)
	}

	time.Sleep(300 * time.Millisecond)
	if _, err := producer.Send(ctx, []byte("count-me"), nil); err != nil {
		t.Fatalf("failed to send: %v", err)
	}

	first := receiveOne(t, msgChan, 10*time.Second)
	if got := first.GetDeliveryCount(); got != 1 {
		t.Fatalf("first delivery_count = %d, want 1", got)
	}

	delayMs := uint64(0)
	reason := "verify delivery count"
	if _, err := consumer.Nack(ctx, first, &delayMs, &reason); err != nil {
		t.Fatalf("failed to nack: %v", err)
	}

	second := receiveOne(t, msgChan, 10*time.Second)
	if got := second.GetDeliveryCount(); got != 2 {
		t.Fatalf("redelivery delivery_count = %d, want 2", got)
	}

	if _, err := consumer.Ack(ctx, second); err != nil {
		t.Fatalf("failed to ack: %v", err)
	}
}

