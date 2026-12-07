package danube

import "errors"

// ConsumerBuilder is a builder for creating a new Consumer instance. It allows
// setting various properties for the consumer such as topic, name, subscription,
// subscription type, and options.
type ConsumerBuilder struct {
	client           *DanubeClient
	topic            string
	consumerName     string
	subscription     string
	subscriptionType *SubType
	consumerOptions  ConsumerOptions
	keyFilters       []string
	initialPosition  InitialPosition
}

func newConsumerBuilder(client *DanubeClient) *ConsumerBuilder {
	return &ConsumerBuilder{
		client:          client,
		initialPosition: InitialPositionLatest,
	}
}

// WithTopic sets the topic name for the consumer. This is a required field.
//
// Parameters:
// - topic: The name of the topic for the consumer.
func (b *ConsumerBuilder) WithTopic(topic string) *ConsumerBuilder {
	b.topic = topic
	return b
}

// WithConsumerName sets the name of the consumer. This is a required field.
//
// Parameters:
// - name: The name assigned to the consumer instance.
func (b *ConsumerBuilder) WithConsumerName(name string) *ConsumerBuilder {
	b.consumerName = name
	return b
}

// WithSubscription sets the name of the subscription for the consumer. This is a required field.
//
// Parameters:
// - subscription: The name of the subscription for the consumer.
func (b *ConsumerBuilder) WithSubscription(subscription string) *ConsumerBuilder {
	b.subscription = subscription
	return b
}

// WithSubscriptionType sets the type of subscription for the consumer. This field is optional.
//
// Parameters:
// - subType: The type of subscription (e.g., EXCLUSIVE, SHARED, FAILOVER, KEY_SHARED).
func (b *ConsumerBuilder) WithSubscriptionType(subType SubType) *ConsumerBuilder {
	b.subscriptionType = &subType
	return b
}

// WithOptions sets the configuration options for the consumer.
func (b *ConsumerBuilder) WithOptions(options ConsumerOptions) *ConsumerBuilder {
	b.consumerOptions = options
	return b
}

// WithKeyFilter adds a key filter pattern for KeyShared subscriptions.
// Uses glob syntax: "user-*", "eu-west-?", "*"
func (b *ConsumerBuilder) WithKeyFilter(pattern string) *ConsumerBuilder {
	b.keyFilters = append(b.keyFilters, pattern)
	return b
}

// WithKeyFilters adds multiple key filter patterns for KeyShared subscriptions.
func (b *ConsumerBuilder) WithKeyFilters(patterns []string) *ConsumerBuilder {
	b.keyFilters = append(b.keyFilters, patterns...)
	return b
}

// WithInitialPosition sets where the subscription starts reading if this consumer creates it.
// Defaults to InitialPositionLatest.
//
// The position is used only when the subscription does not exist yet. InitialPositionEarliest
// reads the oldest message the topic still retains (reliable topics only).
func (b *ConsumerBuilder) WithInitialPosition(position InitialPosition) *ConsumerBuilder {
	b.initialPosition = position
	return b
}

// Build creates a new Consumer instance using the settings configured in the ConsumerBuilder.
// It performs validation to ensure that all required fields are set before creating the consumer.
//
// Returns:
// - *Consumer: A pointer to the newly created Consumer instance if successful.
// - error: An error if required fields are missing or if consumer creation fails.
func (b *ConsumerBuilder) Build() (*Consumer, error) {
	if b.topic == "" || b.consumerName == "" || b.subscription == "" {
		return nil, errors.New("missing required fields")
	}
	return newConsumer(
		b.client,
		b.topic,
		b.consumerName,
		b.subscription,
		b.subscriptionType,
		b.consumerOptions,
		b.keyFilters,
		b.initialPosition,
	), nil
}

// ConsumerOptions configures retry behavior for consumers.
type ConsumerOptions struct {
	MaxRetries    int   // Maximum retry attempts for receive/subscribe operations.
	BaseBackoffMs int64 // Base backoff in milliseconds.
	MaxBackoffMs  int64 // Maximum backoff in milliseconds.
}
