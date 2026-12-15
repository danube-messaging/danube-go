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

// topicProducer represents a message producer that is responsible for sending
// messages to a specific topic or partition on a message broker.
type topicProducer struct {
	client            *DanubeClient
	topic             string                      // name of the topic to which the producer sends messages.
	producerName      string                      // name assigned to the producer instance.
	producerID        uint64                      // The unique identifier for the producer, provided by broker
	requestID         atomic.Uint64               // atomic counter for generating unique request IDs.
	schemaRef         *proto.SchemaReference      // optional schema registry reference
	schemaID          *uint64                     // resolved schema id
	schemaVersion     *uint32                     // resolved schema version
	dispatch_strategy *ConfigDispatchStrategy     // The way the messages will be delivered to consumers
	producerOptions   ProducerOptions             // Options that configure the behavior of the producer.
	streamClient      proto.ProducerServiceClient // gRPC client used for communication with the message broker.
	stopSignal        *atomic.Bool                // An atomic boolean signal used to indicate if the producer should stop.
	hcMu              sync.Mutex
	healthCheckCancel context.CancelFunc
	brokerAddr        string // the internal broker identity address
	connectURL        string // the client-facing connect address (may be proxy)
	proxy             bool   // whether connection goes through a proxy
	retryManager      retryManager
}

func newTopicProducer(
	client *DanubeClient,
	topic string,
	producerName string,
	schemaRef *proto.SchemaReference,
	dispatch_strategy *ConfigDispatchStrategy,
	producerOptions ProducerOptions,
) topicProducer {
	retryManager := newRetryManager(producerOptions.MaxRetries, producerOptions.BaseBackoffMs, producerOptions.MaxBackoffMs)

	return topicProducer{
		client:            client,
		topic:             topic,
		producerName:      producerName,
		producerID:        0,
		requestID:         atomic.Uint64{},
		schemaRef:         schemaRef,
		dispatch_strategy: dispatch_strategy,
		producerOptions:   producerOptions,
		streamClient:      nil,
		stopSignal:        &atomic.Bool{},
		brokerAddr:        client.URI,
		connectURL:        client.URI,
		proxy:             false,
		retryManager:      retryManager,
	}
}

func (p *topicProducer) stop() {
	p.stopSignal.Store(true)
	p.cancelHealthCheck()
}

func (p *topicProducer) cancelHealthCheck() {
	p.hcMu.Lock()
	cancel := p.healthCheckCancel
	p.healthCheckCancel = nil
	p.hcMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (p *topicProducer) setHealthCheckCancel(cancel context.CancelFunc) {
	p.hcMu.Lock()
	prev := p.healthCheckCancel
	p.healthCheckCancel = cancel
	p.hcMu.Unlock()
	if prev != nil {
		prev()
	}
}

// create initializes the producer and registers it with the message broker.
func (p *topicProducer) create(ctx context.Context) (uint64, error) {
	p.lookupNewBroker(ctx)

	attempts := 0

	for {
		producerID, err := p.tryCreate(ctx)
		if err == nil {
			return producerID, nil
		}

		if !p.retryManager.isRetryable(err) {
			return 0, err
		}

		attempts++
		if attempts > p.retryManager.maxRetriesValue() {
			return 0, err
		}

		p.lookupNewBroker(ctx)
		backoff := p.retryManager.calculateBackoff(attempts - 1)
		if sleepErr := sleepWithContext(ctx, backoff); sleepErr != nil {
			return 0, sleepErr
		}
	}
}

func (p *topicProducer) tryCreate(ctx context.Context) (uint64, error) {
	p.cancelHealthCheck()

	// Resolve the schema first: an unknown subject or version fails here,
	// before a producer is registered on the broker.
	if p.schemaRef != nil {
		schemaID, schemaVersion, err := p.resolveSchemaMetadata(ctx, p.schemaRef)
		if err != nil {
			return 0, err
		}
		p.schemaID = &schemaID
		p.schemaVersion = &schemaVersion
	}

	if err := p.connect(); err != nil {
		return 0, err
	}

	if p.dispatch_strategy == nil {
		p.dispatch_strategy = NewConfigDispatchStrategy()
	}

	req := &proto.ProducerRequest{
		RequestId:          p.requestID.Add(1),
		ProducerName:       p.producerName,
		TopicName:          p.topic,
		SchemaRef:          p.schemaRef,
		ProducerAccessMode: proto.ProducerAccessMode_Shared,
		DispatchStrategy:   p.dispatch_strategy.toProtoDispatchStrategy(),
	}

	ctxWithAuth, err := p.client.authService.attachTokenIfNeeded(ctx, p.connectURL)
	if err != nil {
		return 0, err
	}
	ctxWithProxy := insertProxyHeader(ctxWithAuth, p.brokerAddr, p.proxy)

	resp, err := p.streamClient.CreateProducer(ctxWithProxy, req)
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return 0, fmt.Errorf("producer already exists: %w", err)
		}
		return 0, err
	}

	p.producerID = resp.ProducerId

	if cancel, err := p.client.healthCheckService.startHealthCheck(
		p.connectURL,
		p.brokerAddr,
		p.proxy,
		proto.HealthCheckRequest_Producer,
		p.producerID,
		p.stopSignal,
	); err == nil {
		p.setHealthCheckCancel(cancel)
	}

	return p.producerID, nil
}

func (p *topicProducer) lookupNewBroker(ctx context.Context) {
	if addr, err := p.client.lookupService.handleLookup(ctx, p.connectURL, p.topic); err == nil {
		p.brokerAddr = addr.BrokerURL
		p.connectURL = addr.ConnectURL
		p.proxy = addr.Proxy
	}
}

// send sends a message to the topic associated with this producer.
func (p *topicProducer) send(ctx context.Context, data []byte, attributes map[string]string, routingKey *string) (uint64, error) {
	if p.streamClient == nil {
		return 0, unrecoverableError("Send: producer is not connected")
	}

	if attributes == nil {
		attributes = make(map[string]string)
	}

	publishTime := uint64(time.Now().UnixMilli())

	msgID := &proto.MsgID{
		ProducerId: p.producerID,
		TopicName:  p.topic,
		BrokerAddr: p.brokerAddr,
	}

	req := &proto.StreamMessage{
		RequestId:        p.requestID.Add(1),
		MsgId:            msgID,
		Payload:          data,
		PublishTime:      publishTime,
		ProducerName:     p.producerName,
		SubscriptionName: "",
		Attributes:       attributes,
		SchemaId:         p.schemaID,
		SchemaVersion:    p.schemaVersion,
		RoutingKey:       routingKey,
	}

	ctxWithAuth, err := p.client.authService.attachTokenIfNeeded(ctx, p.connectURL)
	if err != nil {
		return 0, err
	}
	ctxWithProxy := insertProxyHeader(ctxWithAuth, p.brokerAddr, p.proxy)

	res, err := p.streamClient.SendMessage(ctxWithProxy, req)
	if err != nil {
		return 0, err
	}

	return res.RequestId, nil
}

func (p *topicProducer) connect() error {
	conn, err := p.client.connectionManager.getConnection(p.brokerAddr, p.connectURL)
	if err != nil {
		return err
	}
	p.streamClient = proto.NewProducerServiceClient(conn.grpcConn)
	return nil
}

func (p *topicProducer) resolveSchemaMetadata(ctx context.Context, schemaRef *proto.SchemaReference) (uint64, uint32, error) {
	client := p.client.Schema()

	if schemaRef == nil {
		return 0, 0, schemaError("schema reference is nil")
	}

	// Versions start at 1: a zero version is a caller bug, caught before any RPC.
	if zeroVersionRef(schemaRef) {
		return 0, 0, schemaError("schema version 0 is not valid for subject '%s'; versions start at 1", schemaRef.GetSubject())
	}

	switch ref := schemaRef.GetVersionRef().(type) {
	case *proto.SchemaReference_PinnedVersion:
		latest, err := client.GetLatestSchema(ctx, schemaRef.GetSubject())
		if err != nil {
			return 0, 0, err
		}
		if ref.PinnedVersion > latest.Version {
			return 0, 0, schemaError("pinned version %d does not exist for subject '%s'; latest version is %d", ref.PinnedVersion, schemaRef.GetSubject(), latest.Version)
		}
		if ref.PinnedVersion == latest.Version {
			return latest.SchemaID, latest.Version, nil
		}
		version := ref.PinnedVersion
		pinned, err := client.GetSchemaVersion(ctx, latest.SchemaID, &version)
		if err != nil {
			return 0, 0, err
		}
		return pinned.SchemaID, pinned.Version, nil
	case *proto.SchemaReference_MinVersion:
		latest, err := client.GetLatestSchema(ctx, schemaRef.GetSubject())
		if err != nil {
			return 0, 0, err
		}
		if latest.Version < ref.MinVersion {
			return 0, 0, schemaError("latest version %d does not meet minimum version requirement %d for subject '%s'", latest.Version, ref.MinVersion, schemaRef.GetSubject())
		}
		return latest.SchemaID, latest.Version, nil
	case *proto.SchemaReference_UseLatest:
		latest, err := client.GetLatestSchema(ctx, schemaRef.GetSubject())
		if err != nil {
			return 0, 0, err
		}
		return latest.SchemaID, latest.Version, nil
	default:
		latest, err := client.GetLatestSchema(ctx, schemaRef.GetSubject())
		if err != nil {
			return 0, 0, err
		}
		return latest.SchemaID, latest.Version, nil
	}
}

// zeroVersionRef reports whether a schema reference pins or requires version 0.
func zeroVersionRef(ref *proto.SchemaReference) bool {
	switch v := ref.GetVersionRef().(type) {
	case *proto.SchemaReference_PinnedVersion:
		return v.PinnedVersion == 0
	case *proto.SchemaReference_MinVersion:
		return v.MinVersion == 0
	default:
		return false
	}
}
