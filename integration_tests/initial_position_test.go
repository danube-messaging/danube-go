package integration_tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestInitialPositionEarliestReadsRetainedMessages(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/init_pos_earliest")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("init_pos_prod").
		WithReliableDispatch().
		Build()
	if err != nil {
		t.Fatalf("failed to build producer: %v", err)
	}
	if err := producer.Create(ctx); err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	// Publish BEFORE any subscription exists
	for i := 0; i < 3; i++ {
		if _, err := producer.Send(ctx, []byte(fmt.Sprintf("msg-%d", i)), nil); err != nil {
			t.Fatalf("failed to send msg-%d: %v", i, err)
		}
	}

	// Earliest consumer should receive all 3 pre-published messages
	earliestConsumer, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("cons_earliest").
		WithSubscription("sub_earliest").
		WithSubscriptionType(danube.Exclusive).
		WithInitialPosition(danube.InitialPositionEarliest).
		Build()
	if err != nil {
		t.Fatalf("failed to build earliest consumer: %v", err)
	}
	if err := earliestConsumer.Subscribe(ctx); err != nil {
		t.Fatalf("failed to subscribe earliest consumer: %v", err)
	}
	defer earliestConsumer.Close()

	msgChan, err := earliestConsumer.Receive(ctx)
	if err != nil {
		t.Fatalf("failed to receive: %v", err)
	}

	msgs := receiveMessages(t, msgChan, 3, 10*time.Second)
	for i, m := range msgs {
		want := fmt.Sprintf("msg-%d", i)
		if got := string(m.GetPayload()); got != want {
			t.Fatalf("earliest msg[%d] = %q, want %q", i, got, want)
		}
		if _, err := earliestConsumer.Ack(ctx, m); err != nil {
			t.Fatalf("failed to ack earliest msg[%d]: %v", i, err)
		}
	}

	// Latest consumer on a fresh subscription should NOT receive the 3 old messages
	latestConsumer, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("cons_latest").
		WithSubscription("sub_latest").
		WithSubscriptionType(danube.Exclusive).
		WithInitialPosition(danube.InitialPositionLatest).
		Build()
	if err != nil {
		t.Fatalf("failed to build latest consumer: %v", err)
	}
	if err := latestConsumer.Subscribe(ctx); err != nil {
		t.Fatalf("failed to subscribe latest consumer: %v", err)
	}
	defer latestConsumer.Close()

	latestChan, err := latestConsumer.Receive(ctx)
	if err != nil {
		t.Fatalf("failed to receive on latest: %v", err)
	}

	time.Sleep(300 * time.Millisecond)
	if _, err := producer.Send(ctx, []byte("msg-after"), nil); err != nil {
		t.Fatalf("failed to send msg-after: %v", err)
	}

	msg := receiveOne(t, latestChan, 10*time.Second)
	if got := string(msg.GetPayload()); got != "msg-after" {
		t.Fatalf("latest consumer got %q, want %q", got, "msg-after")
	}
	if _, err := latestConsumer.Ack(ctx, msg); err != nil {
		t.Fatalf("failed to ack latest msg: %v", err)
	}
}

func TestInitialPositionEarliestRejectedOnNonReliableTopic(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/init_pos_nonrel")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("init_pos_nonrel_prod").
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
		WithConsumerName("cons_nonrel_earliest").
		WithSubscription("sub_nonrel_earliest").
		WithInitialPosition(danube.InitialPositionEarliest).
		Build()
	if err != nil {
		t.Fatalf("failed to build consumer: %v", err)
	}
	if err := consumer.Subscribe(ctx); err == nil {
		consumer.Close()
		t.Fatal("expected Subscribe with InitialPositionEarliest on non-reliable topic to fail")
	}
}

