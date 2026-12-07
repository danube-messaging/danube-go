package integration_tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestRequestReplyRoundTripAndTimeout(t *testing.T) {
	client := setupClient(t)
	reqTopic := uniqueTopic("/default/rr_req")
	replyTopic := uniqueTopic("/default/rr_reply")
	ctx := context.Background()

	// Pre-create request topic and start responder
	reqCons, err := client.NewConsumer().
		WithTopic(reqTopic).
		WithConsumerName("rr_worker").
		WithSubscription("rr_worker_sub").
		WithSubscriptionType(danube.Exclusive).
		Build()
	if err != nil {
		t.Fatalf("failed to build worker consumer: %v", err)
	}

	// Ensure requestTopic exists before subscribing
	initProd, err := client.NewProducer().
		WithTopic(reqTopic).
		WithName("rr_init").
		Build()
	if err != nil {
		t.Fatalf("failed to build init producer: %v", err)
	}
	if err := initProd.Create(ctx); err != nil {
		t.Fatalf("failed to create request topic: %v", err)
	}
	initProd.Close()

	if err := reqCons.Subscribe(ctx); err != nil {
		t.Fatalf("failed to subscribe worker: %v", err)
	}
	defer reqCons.Close()

	reqChan, err := reqCons.Receive(ctx)
	if err != nil {
		t.Fatalf("failed to receive on worker: %v", err)
	}

	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		req := receiveOne(t, reqChan, 10*time.Second)
		_, _ = reqCons.Ack(ctx, req)

		attrs := req.GetAttributes()
		targetTopic := attrs[danube.AttrReplyTo]
		corrID := attrs[danube.AttrCorrelationID]

		replyProd, err := client.NewProducer().
			WithTopic(targetTopic).
			WithName("rr_responder").
			Build()
		if err != nil {
			return
		}
		if err := replyProd.Create(ctx); err != nil {
			return
		}
		defer replyProd.Close()

		_, _ = replyProd.Send(ctx, []byte(fmt.Sprintf("echo:%s", string(req.GetPayload()))), map[string]string{
			danube.AttrCorrelationID: corrID,
		})
	}()

	time.Sleep(300 * time.Millisecond)

	reply, err := client.RequestReply(ctx, reqTopic, replyTopic, []byte("hello-rpc"), nil, 10*time.Second)
	if err != nil {
		t.Fatalf("RequestReply failed: %v", err)
	}
	if got := string(reply.GetPayload()); got != "echo:hello-rpc" {
		t.Fatalf("reply payload = %q, want %q", got, "echo:hello-rpc")
	}
	<-workerDone

	// Verify timeout when no responder answers
	_, err = client.RequestReply(ctx, reqTopic, replyTopic, []byte("no-one-home"), nil, 500*time.Millisecond)
	if err == nil {
		t.Fatal("expected RequestReply to time out when no responder sends reply")
	}
}

