package danube

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/danube-messaging/danube-go/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// topicConsumer represents a message consumer that subscribes to a topic or topic partition and receives messages.
// It handles communication with the message broker and manages the consumer's state.
type topicConsumer struct {
	client            *DanubeClient
	topicName         string                      // the name of the topic that the consumer subscribes to
	consumerName      string                      // the name assigned to the consumer instance
	consumerID        uint64                      // the unique identifier of the consumer assigned by the broker after subscription
	subscription      string                      // the name of the subscription for the consumer
	subscriptionType  SubType                     // the type of subscription (e.g., EXCLUSIVE, SHARED, FAILOVER, KEY_SHARED)
	keyFilters        []string                    // key filter patterns for KeyShared subscriptions
	initialPosition   InitialPosition             // where a new subscription starts reading
	consumerOptions   ConsumerOptions             // configuration options for the consumer
	requestID         atomic.Uint64               // atomic counter for generating unique request IDs
	streamClient      proto.ConsumerServiceClient // the gRPC client used to communicate with the consumer service
	stopSignal        *atomic.Bool                // atomic boolean flag to indicate if the consumer should be stopped
	hcMu              sync.Mutex
	healthCheckCancel context.CancelFunc // cancels the active health-check loop
	brokerAddr        string             // the internal broker identity address
	connectURL        string             // the client-facing connect address (may be proxy)
	proxy             bool               // whether connection goes through a proxy
	retryManager      retryManager
}

func newTopicConsumer(
	client *DanubeClient,
	topicName, consumerName, subscription string,
	subType *SubType,
	keyFilters []string,
	initialPosition InitialPosition,
	options ConsumerOptions,
) topicConsumer {
	var subscriptionType SubType
	if subType != nil {
		subscriptionType = *subType
	} else {
		subscriptionType = Shared
	}

	retryManager := newRetryManager(options.MaxRetries, options.BaseBackoffMs, options.MaxBackoffMs)

	return topicConsumer{
		client:           client,
		topicName:        topicName,
		consumerName:     consumerName,
		subscription:     subscription,
		subscriptionType: subscriptionType,
		keyFilters:       keyFilters,
		initialPosition:  initialPosition,
		consumerOptions:  options,
		stopSignal:       &atomic.Bool{},
		brokerAddr:       client.URI,
		connectURL:       client.URI,
		proxy:            false,
		retryManager:     retryManager,
	}
}

// stop signals this consumer to stop background activities.
func (c *topicConsumer) stop() {
	c.stopSignal.Store(true)
	c.cancelHealthCheck()
}

func (c *topicConsumer) cancelHealthCheck() {
	c.hcMu.Lock()
	cancel := c.healthCheckCancel
	c.healthCheckCancel = nil
	c.hcMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *topicConsumer) setHealthCheckCancel(cancel context.CancelFunc) {
	c.hcMu.Lock()
	prev := c.healthCheckCancel
	c.healthCheckCancel = cancel
	c.hcMu.Unlock()
	if prev != nil {
		prev()
	}
}

// closeOnBroker tells the broker this consumer is closed so standby or new
// exclusive consumers can take over right away. Best effort, bounded by timeout.
func (c *topicConsumer) closeOnBroker(timeout time.Duration) {
	if c.streamClient == nil || c.consumerID == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ctxWithAuth, err := c.client.authService.attachTokenIfNeeded(ctx, c.connectURL)
	if err != nil {
		return
	}
	ctxWithProxy := insertProxyHeader(ctxWithAuth, c.brokerAddr, c.proxy)

	req := &proto.CloseConsumerRequest{
		RequestId:  c.requestID.Add(1),
		ConsumerId: c.consumerID,
	}

	_, err = c.streamClient.CloseConsumer(ctxWithProxy, req)
	if err != nil && status.Code(err) == codes.Unimplemented {
		// Older broker without CloseConsumer RPC; it will expire the consumer on its own.
	}
	c.streamClient = nil
}

// subscribe initializes the subscription to the topic and starts the health check service.
func (c *topicConsumer) subscribe(ctx context.Context) (uint64, error) {
	// Perform an initial topic lookup to discover the owning broker.
	// This sets brokerAddr, connectURL, and proxy flag so that
	// proxy routing headers are present from the very first RPC.
	c.lookupNewBroker(ctx)

	attempts := 0

	for {
		consumerID, err := c.trySubscribe(ctx)
		if err == nil {
			return consumerID, nil
		}

		if !c.retryManager.isRetryable(err) {
			return 0, err
		}

		attempts++
		if attempts > c.retryManager.maxRetriesValue() {
			return 0, err
		}

		c.lookupNewBroker(ctx)
		backoff := c.retryManager.calculateBackoff(attempts - 1)
		if sleepErr := sleepWithContext(ctx, backoff); sleepErr != nil {
			return 0, sleepErr
		}
	}
}

func (c *topicConsumer) trySubscribe(ctx context.Context) (uint64, error) {
	// Stop the previous registration's health checks before registering again.
	c.cancelHealthCheck()

	if err := c.connect(); err != nil {
		return 0, err
	}

	req := &proto.ConsumerRequest{
		RequestId:        c.requestID.Add(1),
		TopicName:        c.topicName,
		ConsumerName:     c.consumerName,
		Subscription:     c.subscription,
		SubscriptionType: proto.ConsumerRequest_SubscriptionType(c.subscriptionType),
		KeyFilters:       c.keyFilters,
		InitialPosition:  c.initialPosition.toProto(),
	}

	ctxWithAuth, err := c.client.authService.attachTokenIfNeeded(ctx, c.connectURL)
	if err != nil {
		return 0, err
	}
	ctxWithProxy := insertProxyHeader(ctxWithAuth, c.brokerAddr, c.proxy)

	resp, err := c.streamClient.Subscribe(ctxWithProxy, req)
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return 0, fmt.Errorf("consumer already exists: %w", err)
		}
		return 0, err
	}

	c.consumerID = resp.GetConsumerId()

	if cancel, err := c.client.healthCheckService.startHealthCheck(
		c.connectURL,
		c.brokerAddr,
		c.proxy,
		proto.HealthCheckRequest_Consumer,
		c.consumerID,
		c.stopSignal,
	); err == nil {
		c.setHealthCheckCancel(cancel)
	}

	return c.consumerID, nil
}

func (c *topicConsumer) lookupNewBroker(ctx context.Context) {
	if addr, err := c.client.lookupService.handleLookup(ctx, c.connectURL, c.topicName); err == nil {
		c.brokerAddr = addr.BrokerURL
		c.connectURL = addr.ConnectURL
		c.proxy = addr.Proxy
	}
}

func (c *topicConsumer) prepareRequestContext(ctx context.Context) (context.Context, error) {
	ctxWithAuth, err := c.client.authService.attachTokenIfNeeded(ctx, c.connectURL)
	if err != nil {
		return nil, err
	}
	return insertProxyHeader(ctxWithAuth, c.brokerAddr, c.proxy), nil
}

// receive opens the server-streaming ReceiveMessages call on the broker.
func (c *topicConsumer) receive(ctx context.Context) (proto.ConsumerService_ReceiveMessagesClient, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("Receive: consumer is not connected")
	}

	req := &proto.ReceiveRequest{
		RequestId:  c.requestID.Add(1),
		ConsumerId: c.consumerID,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.ReceiveMessages(ctxWithProxy, req)
}

// sendAck sends an acknowledgement for a message to the broker.
func (c *topicConsumer) sendAck(ctx context.Context, reqID uint64, msgID *proto.MsgID, subscriptionName string) (*proto.AckResponse, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("SendAck: consumer is not connected")
	}

	ackReq := &proto.AckRequest{
		RequestId:        reqID,
		MsgId:            msgID,
		SubscriptionName: subscriptionName,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.Ack(ctxWithProxy, ackReq)
}

// sendNack sends a negative acknowledgement for a message to the broker.
func (c *topicConsumer) sendNack(ctx context.Context, reqID uint64, msgID *proto.MsgID, subscriptionName string, delayMs *uint64, reason *string) (*proto.NackResponse, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("SendNack: consumer is not connected")
	}

	nackReq := &proto.NackRequest{
		RequestId:        reqID,
		MsgId:            msgID,
		SubscriptionName: subscriptionName,
		DelayMs:          delayMs,
		Reason:           reason,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.Nack(ctxWithProxy, nackReq)
}

// sendExtendVisibility extends the ack visibility deadline for an in-flight message.
func (c *topicConsumer) sendExtendVisibility(ctx context.Context, reqID uint64, msgID *proto.MsgID, subscriptionName string, extensionMs uint64) (*proto.ExtendVisibilityResponse, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("ExtendVisibility: consumer is not connected")
	}

	req := &proto.ExtendVisibilityRequest{
		RequestId:        reqID,
		MsgId:            msgID,
		SubscriptionName: subscriptionName,
		ExtensionMs:      extensionMs,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.ExtendVisibility(ctxWithProxy, req)
}

// sendReportProgress reports incremental progress checkpoint (<= 64 KiB) and extends visibility.
func (c *topicConsumer) sendReportProgress(ctx context.Context, reqID uint64, msgID *proto.MsgID, subscriptionName string, checkpoint []byte, extensionMs uint64) (*proto.ReportProgressResponse, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("ReportProgress: consumer is not connected")
	}

	req := &proto.ReportProgressRequest{
		RequestId:        reqID,
		MsgId:            msgID,
		SubscriptionName: subscriptionName,
		Checkpoint:       checkpoint,
		ExtensionMs:      extensionMs,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.ReportProgress(ctxWithProxy, req)
}

// sendCancelTaskTree cancels all in-flight and queued tasks under rootMsgID.
func (c *topicConsumer) sendCancelTaskTree(ctx context.Context, reqID uint64, topicName string, rootMsgID string, reason string) (*proto.CancelTaskTreeResponse, error) {
	if c.streamClient == nil {
		return nil, unrecoverableError("CancelTaskTree: consumer is not connected")
	}

	req := &proto.CancelTaskTreeRequest{
		RequestId: reqID,
		TopicName: topicName,
		RootMsgId: rootMsgID,
		Reason:    reason,
	}

	ctxWithProxy, err := c.prepareRequestContext(ctx)
	if err != nil {
		return nil, err
	}

	return c.streamClient.CancelTaskTree(ctxWithProxy, req)
}

func (c *topicConsumer) connect() error {
	conn, err := c.client.connectionManager.getConnection(c.brokerAddr, c.connectURL)
	if err != nil {
		return err
	}
	c.streamClient = proto.NewConsumerServiceClient(conn.grpcConn)
	return nil
}
