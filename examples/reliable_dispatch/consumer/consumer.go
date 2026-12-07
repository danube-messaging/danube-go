package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/danube-messaging/danube-go"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := danube.NewClient().ServiceURL("http://127.0.0.1:6650").Build()
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	topic := "/default/topic_reliable"
	consumerName := "consumer_reliable"
	subscriptionName := "subscription_reliable"

	consumer, err := client.NewConsumer().
		WithConsumerName(consumerName).
		WithTopic(topic).
		WithSubscription(subscriptionName).
		WithSubscriptionType(danube.Exclusive).
		WithInitialPosition(danube.InitialPositionEarliest).
		Build()
	if err != nil {
		log.Fatalf("Failed to initialize the consumer: %v", err)
	}

	if err := consumer.Subscribe(ctx); err != nil {
		log.Fatalf("Failed to subscribe: %v", err)
	}
	defer consumer.Close()
	log.Printf("The Consumer %s was created", consumerName)

	stream, err := consumer.Receive(ctx)
	if err != nil {
		log.Fatalf("Failed to receive messages: %v", err)
	}

	for msg := range stream {
		fmt.Printf("Received message: %s, topic: %s, offset: %d, delivery: %d\n",
			string(msg.GetPayload()),
			msg.GetMsgId().GetTopicName(),
			msg.GetMsgId().GetTopicOffset(),
			msg.GetDeliveryCount(),
		)

		if _, err := consumer.Ack(context.Background(), msg); err != nil {
			log.Fatalf("Failed to acknowledge message: %v", err)
		}
	}
}
