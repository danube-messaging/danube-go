package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/danube-messaging/danube-go"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	client, err := danube.NewClient().ServiceURL("http://127.0.0.1:6650").Build()
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	requestTopic := "/default/agent_requests"
	replyTopic := "/default/agent_replies"

	// Ensure requestTopic exists before subscribing the responder
	initProd, err := client.NewProducer().
		WithTopic(requestTopic).
		WithName("rr_init").
		Build()
	if err != nil {
		log.Fatalf("failed to build init producer: %v", err)
	}
	if err := initProd.Create(ctx); err != nil {
		log.Fatalf("failed to create request topic: %v", err)
	}
	initProd.Close()

	// Start responder listening on requestTopic
	worker, err := client.NewConsumer().
		WithTopic(requestTopic).
		WithConsumerName("rr_worker").
		WithSubscription("rr_worker_sub").
		WithSubscriptionType(danube.Exclusive).
		Build()
	if err != nil {
		log.Fatalf("failed to build worker consumer: %v", err)
	}
	if err := worker.Subscribe(ctx); err != nil {
		log.Fatalf("failed to subscribe worker: %v", err)
	}
	defer worker.Close()

	reqStream, err := worker.Receive(ctx)
	if err != nil {
		log.Fatalf("failed to start worker receive: %v", err)
	}

	go func() {
		for req := range reqStream {
			_, _ = worker.Ack(context.Background(), req)

			attrs := req.GetAttributes()
			targetTopic := attrs[danube.AttrReplyTo]
			corrID := attrs[danube.AttrCorrelationID]

			replyProd, err := client.NewProducer().
				WithTopic(targetTopic).
				WithName("rr_responder").
				Build()
			if err != nil {
				log.Printf("responder producer build error: %v", err)
				continue
			}
			if err := replyProd.Create(context.Background()); err != nil {
				log.Printf("responder producer create error: %v", err)
				continue
			}

			respPayload := fmt.Sprintf("reply to %q", string(req.GetPayload()))
			if _, err := replyProd.Send(context.Background(), []byte(respPayload), map[string]string{
				danube.AttrCorrelationID: corrID,
			}); err != nil {
				log.Printf("responder send error: %v", err)
			}
			replyProd.Close()
		}
	}()

	time.Sleep(300 * time.Millisecond)

	reply, err := client.RequestReply(ctx, requestTopic, replyTopic, []byte("ping"), nil, 5*time.Second)
	if err != nil {
		log.Fatalf("RequestReply failed: %v", err)
	}

	fmt.Printf("Received reply: %s\n", string(reply.GetPayload()))
}

