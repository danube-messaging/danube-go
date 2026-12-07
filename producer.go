package danube

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/danube-messaging/danube-go/proto"
)

// Producer represents a message producer that is responsible for sending
// messages to a specific partitioned or non-partitioned topic on a message broker.
// It handles producer creation, message sending, and maintains the producer's state.
type Producer struct {
	mu                sync.Mutex
	client            *DanubeClient
	topicName         string                  // Name of the topic to which the producer sends messages.
	schemaRef         *proto.SchemaReference  // Schema registry reference (optional)
	dispatch_strategy *ConfigDispatchStrategy // The way the messages will be delivered to consumers
	producerName      string                  // Name assigned to the producer instance.
	partitions        int32                   // The number of partitions for the topic
	messageRouter     *messageRouter          // The way the messages will be delivered to consumers
	producers         []*topicProducer        // All the underhood producers, for sending messages to topic partitions
	producerOptions   ProducerOptions         // Options that configure the behavior of the producer.
}

func newProducer(
	client *DanubeClient,
	topicName string,
	partitions int32,
	producerName string,
	schemaRef *proto.SchemaReference,
	dispatch_strategy *ConfigDispatchStrategy,
	producerOptions ProducerOptions,
) *Producer {
	if dispatch_strategy == nil {
		dispatch_strategy = NewConfigDispatchStrategy()
	}

	return &Producer{
		client:            client,
		topicName:         topicName,
		schemaRef:         schemaRef,
		dispatch_strategy: dispatch_strategy,
		producerName:      producerName,
		partitions:        partitions, // 0 for non-partitioned or auto-discovered
		messageRouter:     nil,
		producerOptions:   producerOptions,
	}
}

// Create initializes the producer and registers it with the message brokers.
//
// When WithPartitions was not specified (0), Create checks the broker for existing
// partitions of the topic and attaches to all of them automatically.
func (p *Producer) Create(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var topicProducers []*topicProducer

	if p.partitions == 0 {
		discovered, _ := p.client.lookupService.topicPartitions(ctx, p.client.URI, p.topicName)
		if len(discovered) > 1 || (len(discovered) == 1 && strings.Contains(discovered[0], "-part-")) {
			count := int32(len(discovered))
			p.partitions = count
			if p.messageRouter == nil {
				p.messageRouter = newMessageRouter(count)
			}
			for i, topic := range discovered {
				tp := newTopicProducer(
					p.client,
					topic,
					fmt.Sprintf("%s-%d", p.producerName, i),
					p.schemaRef,
					p.dispatch_strategy,
					p.producerOptions,
				)
				topicProducers = append(topicProducers, &tp)
			}
		} else {
			tp := newTopicProducer(
				p.client,
				p.topicName,
				p.producerName,
				p.schemaRef,
				p.dispatch_strategy,
				p.producerOptions,
			)
			topicProducers = []*topicProducer{&tp}
		}
	} else {
		if p.messageRouter == nil {
			p.messageRouter = newMessageRouter(p.partitions)
		}
		topicProducers = make([]*topicProducer, p.partitions)
		for partitionID := int32(0); partitionID < p.partitions; partitionID++ {
			topicName := fmt.Sprintf("%s-part-%d", p.topicName, partitionID)
			producerName := fmt.Sprintf("%s-%d", p.producerName, partitionID)
			tp := newTopicProducer(
				p.client,
				topicName,
				producerName,
				p.schemaRef,
				p.dispatch_strategy,
				p.producerOptions,
			)
			topicProducers[partitionID] = &tp
		}
	}

	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error

	for _, tp := range topicProducers {
		tp := tp
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := tp.create(ctx); err != nil {
				errOnce.Do(func() {
					firstErr = err
				})
			}
		}()
	}

	wg.Wait()

	if firstErr != nil {
		for _, tp := range topicProducers {
			tp.stop()
		}
		return firstErr
	}

	p.producers = topicProducers
	return nil
}

// Send sends a message to the topic associated with this producer.
func (p *Producer) Send(ctx context.Context, data []byte, attributes map[string]string) (uint64, error) {
	return p.sendInternal(ctx, data, attributes, nil)
}

// SendWithKey sends a message with a routing key for Key-Shared subscriptions.
func (p *Producer) SendWithKey(ctx context.Context, data []byte, attributes map[string]string, routingKey string) (uint64, error) {
	return p.sendInternal(ctx, data, attributes, &routingKey)
}

func (p *Producer) sendInternal(ctx context.Context, data []byte, attributes map[string]string, routingKey *string) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var partitionID int32
	if routingKey != nil {
		partitionID = p.selectPartitionForKey(*routingKey)
	} else {
		partitionID = p.selectPartition()
	}

	if partitionID < 0 || partitionID >= int32(len(p.producers)) {
		return 0, fmt.Errorf("partition ID %d out of range (producers=%d)", partitionID, len(p.producers))
	}

	retryManager := newRetryManager(p.producerOptions.MaxRetries, p.producerOptions.BaseBackoffMs, p.producerOptions.MaxBackoffMs)
	attempts := 0

	for {
		requestID, err := p.producers[partitionID].send(ctx, data, attributes, routingKey)
		if err == nil {
			return requestID, nil
		}

		if isUnrecoverable(err) {
			if err := p.recreateProducer(ctx, partitionID); err != nil {
				return 0, err
			}
			attempts = 0
			continue
		}

		if retryManager.isRetryable(err) {
			attempts++
			if attempts > retryManager.maxRetriesValue() {
				if err := p.lookupAndRecreate(ctx, partitionID, err); err != nil {
					return 0, err
				}
				attempts = 0
				continue
			}
			backoff := retryManager.calculateBackoff(attempts - 1)
			if sleepErr := sleepWithContext(ctx, backoff); sleepErr != nil {
				return 0, sleepErr
			}
			continue
		}

		return 0, err
	}
}

// Close stops background health-check tasks for all partition producers.
func (p *Producer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tp := range p.producers {
		tp.stop()
	}
}

func (p *Producer) selectPartition() int32 {
	if p.partitions > 0 && p.messageRouter != nil {
		return p.messageRouter.roundRobin()
	}
	return 0
}

func (p *Producer) selectPartitionForKey(routingKey string) int32 {
	if p.partitions > 0 && p.messageRouter != nil {
		return p.messageRouter.keyRoute(routingKey)
	}
	return 0
}

func (p *Producer) recreateProducer(ctx context.Context, partitionID int32) error {
	producer := p.producers[partitionID]
	_, err := producer.create(ctx)
	return err
}

func (p *Producer) lookupAndRecreate(ctx context.Context, partitionID int32, originalErr error) error {
	producer := p.producers[partitionID]
	addr, err := producer.client.lookupService.handleLookup(ctx, producer.connectURL, producer.topic)
	if err != nil {
		return originalErr
	}
	producer.brokerAddr = addr.BrokerURL
	producer.connectURL = addr.ConnectURL
	producer.proxy = addr.Proxy
	_, err = producer.create(ctx)
	return err
}
