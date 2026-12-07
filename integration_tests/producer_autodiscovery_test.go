package integration_tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestProducerAutoDiscoversPartitions(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/prod_autodiscover")
	ctx := context.Background()

	// Create 3-partition topic with first producer
	p1, err := client.NewProducer().
		WithTopic(topic).
		WithName("creator_prod").
		WithPartitions(3).
		Build()
	if err != nil {
		t.Fatalf("failed to build creator producer: %v", err)
	}
	if err := p1.Create(ctx); err != nil {
		t.Fatalf("failed to create partitioned topic: %v", err)
	}
	defer p1.Close()

	// Second producer omits WithPartitions -> should auto-discover all 3 partitions
	p2, err := client.NewProducer().
		WithTopic(topic).
		WithName("attached_prod").
		Build()
	if err != nil {
		t.Fatalf("failed to build attached producer: %v", err)
	}
	if err := p2.Create(ctx); err != nil {
		t.Fatalf("failed to attach producer to partitioned topic: %v", err)
	}
	defer p2.Close()

	consumer, err := client.NewConsumer().
		WithTopic(topic).
		WithConsumerName("autodiscover_cons").
		WithSubscription("autodiscover_sub").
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

	const total = 6
	for i := 0; i < total; i++ {
		if _, err := p2.Send(ctx, []byte(fmt.Sprintf("auto-%d", i)), nil); err != nil {
			t.Fatalf("attached producer failed to send %d: %v", i, err)
		}
	}

	msgs := receiveMessages(t, msgChan, total, 10*time.Second)
	seenTopics := make(map[string]bool)
	for _, m := range msgs {
		seenTopics[m.GetMsgId().GetTopicName()] = true
		if _, err := consumer.Ack(ctx, m); err != nil {
			t.Fatalf("failed to ack: %v", err)
		}
	}
	if len(seenTopics) != 3 {
		t.Fatalf("expected messages across all 3 partitions, saw %d: %#v", len(seenTopics), seenTopics)
	}
}

