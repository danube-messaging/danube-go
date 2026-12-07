package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/danube-messaging/danube-go"
)

type MyMessage struct {
	Field1 string `json:"field1"`
	Field2 int    `json:"field2"`
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := danube.NewClient().ServiceURL("http://127.0.0.1:6650").Build()
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	topic := "/default/topic_json"
	consumerName := "consumer_json"
	subscriptionName := "subscription_json"

	consumer, err := client.NewConsumer().
		WithConsumerName(consumerName).
		WithTopic(topic).
		WithSubscription(subscriptionName).
		WithSubscriptionType(danube.Exclusive).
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
		var myMessage MyMessage
		if err := json.Unmarshal(msg.GetPayload(), &myMessage); err != nil {
			log.Printf("Failed to decode message: %v", err)
		} else {
			fmt.Printf("Received message: %+v\n", myMessage)
			if _, err := consumer.Ack(context.Background(), msg); err != nil {
				log.Fatalf("Failed to acknowledge message: %v", err)
			}
		}
	}
}
