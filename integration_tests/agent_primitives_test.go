package integration_tests

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	danube "github.com/danube-messaging/danube-go"
)

func TestAgentExtendLeaseAndReportProgress(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/agent_lease_progress")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("agent_prod").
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
		WithConsumerName("agent_cons").
		WithSubscription("agent_sub").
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
	if _, err := producer.Send(ctx, []byte("long-running-agent-step"), nil); err != nil {
		t.Fatalf("failed to send: %v", err)
	}

	first := receiveOne(t, msgChan, 10*time.Second)

	leaseResp, err := consumer.ExtendLease(ctx, first, 5000)
	if err != nil {
		t.Fatalf("ExtendLease failed: %v", err)
	}
	if !leaseResp.GetSuccess() || leaseResp.GetNewDeadlineMs() == 0 {
		t.Fatalf("unexpected ExtendLease response: %+v", leaseResp)
	}

	checkpoint := []byte(`{"step":3,"cursor":"page-42"}`)
	progResp, err := consumer.ReportProgress(ctx, first, checkpoint, 5000)
	if err != nil {
		t.Fatalf("ReportProgress failed: %v", err)
	}
	if !progResp.GetAccepted() {
		t.Fatalf("expected ReportProgress accepted=true")
	}

	delayMs := uint64(50)
	reason := "simulate worker handoff"
	if _, err := consumer.Nack(ctx, first, &delayMs, &reason); err != nil {
		t.Fatalf("Nack failed: %v", err)
	}

	redelivered := receiveOne(t, msgChan, 10*time.Second)
	encoded, ok := redelivered.GetAttributes()[danube.AttrCheckpointB64]
	if !ok {
		t.Fatalf("expected %s attribute on redelivered message, got %#v", danube.AttrCheckpointB64, redelivered.GetAttributes())
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("failed to decode checkpoint base64: %v", err)
	}
	if string(decoded) != string(checkpoint) {
		t.Fatalf("checkpoint mismatch: got %q, want %q", string(decoded), string(checkpoint))
	}

	if _, err := consumer.Ack(ctx, redelivered); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
}

func TestAgentCancelTaskTreeSkipsCancelledDescendants(t *testing.T) {
	client := setupClient(t)
	topic := uniqueTopic("/default/agent_cancel_tree")
	ctx := context.Background()

	producer, err := client.NewProducer().
		WithTopic(topic).
		WithName("cancel_prod").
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
		WithConsumerName("cancel_cons").
		WithSubscription("cancel_sub").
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

	cancelledRoot := "root-task-abort-42"
	cancelResp, err := consumer.CancelTaskTree(ctx, topic, cancelledRoot, "cancelled by integration test")
	if err != nil {
		t.Fatalf("CancelTaskTree failed: %v", err)
	}
	if !cancelResp.GetCancelled() {
		t.Fatalf("expected cancelled=true")
	}

	// Message under cancelled root should be skipped by broker
	if _, err := producer.Send(ctx, []byte("cancelled-child"), map[string]string{
		danube.AttrRootMsgID: cancelledRoot,
	}); err != nil {
		t.Fatalf("failed to send cancelled child: %v", err)
	}

	// Unrelated message should be delivered
	if _, err := producer.Send(ctx, []byte("unrelated-task"), map[string]string{
		danube.AttrRootMsgID: "root-task-healthy-99",
	}); err != nil {
		t.Fatalf("failed to send unrelated task: %v", err)
	}

	msg := receiveOne(t, msgChan, 10*time.Second)
	if got := string(msg.GetPayload()); got != "unrelated-task" {
		t.Fatalf("expected unrelated-task, got %q", got)
	}
	if _, err := consumer.Ack(ctx, msg); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
}

