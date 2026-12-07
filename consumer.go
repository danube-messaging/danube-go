package danube

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/danube-messaging/danube-go/proto"
)

const closeRPCTimeout = 2 * time.Second

// SubType is the type of subscription (e.g., Exclusive, Shared, FailOver, KeyShared).
type SubType int

const (
	// Exclusive - only one consumer can subscribe to a specific subscription.
	Exclusive SubType = iota
	// Shared - multiple consumers can subscribe, messages are delivered round-robin.
	Shared
	// FailOver - multiple consumers can subscribe, and one actively receives messages.
	FailOver
	// KeyShared - messages with the same routing key always go to the same consumer, in order.
	KeyShared
)

// InitialPosition controls where a new subscription starts reading.
//
// Used only when the subscription is created: an existing subscription keeps its
// position regardless of what a joining consumer specifies.
type InitialPosition int

const (
	// InitialPositionLatest starts at messages published after the subscription is created (default).
	InitialPositionLatest InitialPosition = iota
	// InitialPositionEarliest starts at the oldest message the topic still retains (reliable topics only).
	InitialPositionEarliest
)

func (p InitialPosition) toProto() proto.ConsumerRequest_InitialPosition {
	switch p {
	case InitialPositionEarliest:
		return proto.ConsumerRequest_Earliest
	default:
		return proto.ConsumerRequest_Latest
	}
}

// Consumer represents a message consumer that subscribes to a topic and receives messages.
// It handles communication with the message broker and manages the consumer's state.
type Consumer struct {
	mu               sync.Mutex
	client           *DanubeClient
	topicName        string                    // the name of the topic that the consumer subscribes to
	consumerName     string                    // the name assigned to the consumer instance
	consumers        map[string]*topicConsumer // the map between the partitioned topic name and the consumer instance
	subscription     string                    // the name of the subscription for the consumer
	subscriptionType SubType                   // the type of subscription (e.g., EXCLUSIVE, SHARED, FAILOVER, KEY_SHARED)
	consumerOptions  ConsumerOptions           // configuration options for the consumer
	keyFilters       []string                  // key filter patterns for KeyShared subscriptions
	initialPosition  InitialPosition           // where a new subscription starts reading
	shutdown         *atomic.Bool
	receiveCancel    context.CancelFunc
	receiveWg        sync.WaitGroup
}

func newConsumer(
	client *DanubeClient,
	topicName, consumerName, subscription string,
	subType *SubType,
	options ConsumerOptions,
	keyFilters []string,
	initialPosition InitialPosition,
) *Consumer {
	var subscriptionType SubType
	if subType != nil {
		subscriptionType = *subType
	} else {
		subscriptionType = Shared
	}

	return &Consumer{
		client:           client,
		topicName:        topicName,
		consumerName:     consumerName,
		subscription:     subscription,
		subscriptionType: subscriptionType,
		consumerOptions:  options,
		keyFilters:       keyFilters,
		initialPosition:  initialPosition,
		shutdown:         &atomic.Bool{},
	}
}

// Subscribe initializes the subscription to the non-partitioned or partitioned topic and starts the health check service.
func (c *Consumer) Subscribe(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	partitions, err := c.client.lookupService.topicPartitions(ctx, c.client.URI, c.topicName)
	if err != nil {
		return err
	}

	consumers := make(map[string]*topicConsumer, len(partitions))
	var mapMu sync.Mutex
	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once

	for _, partition := range partitions {
		partition := partition
		wg.Add(1)
		go func() {
			defer wg.Done()

			tc := newTopicConsumer(
				c.client,
				partition,
				c.consumerName,
				c.subscription,
				&c.subscriptionType,
				c.keyFilters,
				c.initialPosition,
				c.consumerOptions,
			)

			if _, subErr := tc.subscribe(ctx); subErr != nil {
				errOnce.Do(func() {
					firstErr = subErr
				})
				return
			}

			mapMu.Lock()
			consumers[partition] = &tc
			mapMu.Unlock()
		}()
	}

	wg.Wait()

	if firstErr != nil {
		for _, tc := range consumers {
			tc.stop()
			tc.closeOnBroker(closeRPCTimeout)
		}
		return firstErr
	}

	if len(consumers) == 0 {
		return fmt.Errorf("no partitions found for '%s'", c.topicName)
	}

	c.consumers = consumers

	return nil
}

// Receive starts receiving messages from the subscribed partitioned or non-partitioned topic.
func (c *Consumer) Receive(ctx context.Context) (chan *proto.StreamMessage, error) {
	msgChan := make(chan *proto.StreamMessage, 100)
	ctxWithCancel, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.receiveCancel = cancel
	consumersSnapshot := make([]*topicConsumer, 0, len(c.consumers))
	for _, tc := range c.consumers {
		consumersSnapshot = append(consumersSnapshot, tc)
	}
	c.mu.Unlock()

	retryManager := newRetryManager(c.consumerOptions.MaxRetries, c.consumerOptions.BaseBackoffMs, c.consumerOptions.MaxBackoffMs)

	for _, consumer := range consumersSnapshot {
		consumer := consumer
		c.receiveWg.Add(1)
		go func() {
			defer c.receiveWg.Done()
			partitionReceiveLoop(ctxWithCancel, consumer, msgChan, retryManager, c.shutdown)
		}()
	}

	go func() {
		c.receiveWg.Wait()
		close(msgChan)
	}()

	return msgChan, nil
}

func (c *Consumer) getTopicConsumer(topicName string) (*topicConsumer, error) {
	c.mu.Lock()
	tc, ok := c.consumers[topicName]
	c.mu.Unlock()
	if !ok || tc == nil {
		return nil, unrecoverableError(fmt.Sprintf("TopicConsumer not found for topic %s", topicName))
	}
	return tc, nil
}

// Ack acknowledges a received message.
func (c *Consumer) Ack(ctx context.Context, message *proto.StreamMessage) (*proto.AckResponse, error) {
	if message == nil || message.GetMsgId() == nil {
		return nil, unrecoverableError("Ack: message or msg_id is nil")
	}
	tc, err := c.getTopicConsumer(message.GetMsgId().GetTopicName())
	if err != nil {
		return nil, err
	}
	return tc.sendAck(ctx, message.GetRequestId(), message.GetMsgId(), c.subscription)
}

// Nack sends a negative acknowledgement for a received message.
func (c *Consumer) Nack(ctx context.Context, message *proto.StreamMessage, delayMs *uint64, reason *string) (*proto.NackResponse, error) {
	if message == nil || message.GetMsgId() == nil {
		return nil, unrecoverableError("Nack: message or msg_id is nil")
	}
	tc, err := c.getTopicConsumer(message.GetMsgId().GetTopicName())
	if err != nil {
		return nil, err
	}
	return tc.sendNack(ctx, message.GetRequestId(), message.GetMsgId(), c.subscription, delayMs, reason)
}

// ExtendLease extends the ack visibility lease deadline for an in-flight message on the broker.
func (c *Consumer) ExtendLease(ctx context.Context, message *proto.StreamMessage, extensionMs uint64) (*proto.ExtendVisibilityResponse, error) {
	if message == nil || message.GetMsgId() == nil {
		return nil, unrecoverableError("ExtendLease: message or msg_id is nil")
	}
	tc, err := c.getTopicConsumer(message.GetMsgId().GetTopicName())
	if err != nil {
		return nil, err
	}
	return tc.sendExtendVisibility(ctx, message.GetRequestId(), message.GetMsgId(), c.subscription, extensionMs)
}

// ReportProgress reports an incremental progress checkpoint (<= 64 KiB) and optionally extends the visibility lease.
func (c *Consumer) ReportProgress(ctx context.Context, message *proto.StreamMessage, checkpoint []byte, extensionMs uint64) (*proto.ReportProgressResponse, error) {
	if message == nil || message.GetMsgId() == nil {
		return nil, unrecoverableError("ReportProgress: message or msg_id is nil")
	}
	tc, err := c.getTopicConsumer(message.GetMsgId().GetTopicName())
	if err != nil {
		return nil, err
	}
	return tc.sendReportProgress(ctx, message.GetRequestId(), message.GetMsgId(), c.subscription, checkpoint, extensionMs)
}

// CancelTaskTree cancels all in-flight and queued tasks under rootMsgID on topicName.
func (c *Consumer) CancelTaskTree(ctx context.Context, topicName string, rootMsgID string, reason string) (*proto.CancelTaskTreeResponse, error) {
	tc, err := c.getTopicConsumer(topicName)
	if err != nil {
		return nil, err
	}
	return tc.sendCancelTaskTree(ctx, 0, topicName, rootMsgID, reason)
}

// Close stops receive loops, cancels health checks, and notifies the broker so
// a fail-over standby or new exclusive consumer can take over immediately.
func (c *Consumer) Close() {
	c.shutdown.Store(true)

	c.mu.Lock()
	cancel := c.receiveCancel
	c.receiveCancel = nil
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	c.receiveWg.Wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, consumer := range c.consumers {
		consumer.stop()
		consumer.closeOnBroker(closeRPCTimeout)
	}
}

func partitionReceiveLoop(
	ctx context.Context,
	consumer *topicConsumer,
	msgChan chan<- *proto.StreamMessage,
	retryManager retryManager,
	shutdown *atomic.Bool,
) {
	attempts := 0

	for {
		if shutdown.Load() {
			return
		}

		stream, err := consumer.receive(ctx)
		if err == nil {
			attempts = 0
			for !shutdown.Load() && !consumer.stopSignal.Load() {
				message, recvErr := stream.Recv()
				if recvErr != nil {
					err = recvErr
					break
				}
				select {
				case msgChan <- message:
				case <-ctx.Done():
					return
				}
			}
		}

		if shutdown.Load() || ctx.Err() != nil {
			return
		}

		if consumer.stopSignal.Load() {
			consumer.stopSignal.Store(false)
			if err := resubscribe(ctx, consumer); err != nil {
				return
			}
			continue
		}

		if err != nil && isUnrecoverable(err) {
			if err := resubscribe(ctx, consumer); err != nil {
				return
			}
			attempts = 0
			continue
		}

		if err != nil && retryManager.isRetryable(err) {
			attempts++
			if attempts > retryManager.maxRetriesValue() {
				if err := resubscribe(ctx, consumer); err != nil {
					return
				}
				attempts = 0
				continue
			}
			backoff := retryManager.calculateBackoff(attempts - 1)
			if sleepErr := sleepWithContext(ctx, backoff); sleepErr != nil {
				return
			}
			continue
		}

		if err != nil {
			return
		}
	}
}

func resubscribe(ctx context.Context, consumer *topicConsumer) error {
	_, err := consumer.subscribe(ctx)
	return err
}
