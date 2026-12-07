package danube

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"os"
	"time"

	"github.com/danube-messaging/danube-go/proto"
	"google.golang.org/grpc"
)

// DanubeClient is the main client for interacting with the Danube messaging system.
// It provides methods to create producers and consumers, perform lookups, and retrieve schema information.
type DanubeClient struct {
	URI                string
	connectionManager  *connectionManager
	lookupService      *lookupService
	healthCheckService *healthCheckService
	authService        *authService
}

// NewClient initializes a new DanubeClientBuilder.
func NewClient() *DanubeClientBuilder {
	return &DanubeClientBuilder{}
}

func newDanubeClient(builder DanubeClientBuilder) (*DanubeClient, error) {
	connectionManager := newConnectionManager(builder.connectionOptions)
	authService := newAuthService(connectionManager)

	lookupService := newLookupService(connectionManager, authService)
	healthCheckService := newHealthCheckService(connectionManager, authService)

	return &DanubeClient{
		URI:                builder.URI,
		connectionManager:  connectionManager,
		lookupService:      lookupService,
		healthCheckService: healthCheckService,
		authService:        authService,
	}, nil
}

// NewProducer returns a new ProducerBuilder, which is used to configure and create a Producer instance.
func (dc *DanubeClient) NewProducer() *ProducerBuilder {
	return newProducerBuilder(dc)
}

// NewConsumer returns a new ConsumerBuilder, which is used to configure and create a Consumer instance.
func (dc *DanubeClient) NewConsumer() *ConsumerBuilder {
	return newConsumerBuilder(dc)
}

// Schema returns a SchemaRegistryClient for schema operations.
func (dc *DanubeClient) Schema() *SchemaRegistryClient {
	return newSchemaRegistryClient(dc.connectionManager, dc.authService, dc.URI)
}

// ResolveTopicBroker resolves which broker owns topic via the Discovery service.
func (dc *DanubeClient) ResolveTopicBroker(ctx context.Context, topic string) (*BrokerAddress, error) {
	return dc.lookupService.handleLookup(ctx, dc.URI, topic)
}

// GetBrokerConn returns a cached gRPC ClientConn to a resolved broker (with TLS/mTLS configured).
func (dc *DanubeClient) GetBrokerConn(broker *BrokerAddress) (*grpc.ClientConn, error) {
	if broker == nil {
		return nil, fmt.Errorf("broker address is nil")
	}
	conn, err := dc.connectionManager.getConnection(broker.BrokerURL, broker.ConnectURL)
	if err != nil {
		return nil, err
	}
	return conn.grpcConn, nil
}

// GetServiceConn returns a cached gRPC ClientConn to the service URL configured in the builder.
func (dc *DanubeClient) GetServiceConn() (*grpc.ClientConn, error) {
	conn, err := dc.connectionManager.getConnection(dc.URI, dc.URI)
	if err != nil {
		return nil, err
	}
	return conn.grpcConn, nil
}

// Close closes all cached gRPC client connections managed by this client.
func (dc *DanubeClient) Close() error {
	return dc.connectionManager.close()
}

// RequestReply publishes a request to requestTopic and waits on a Non-Reliable replyTopic
// for a response carrying a matching x-danube-correlation-id attribute.
func (dc *DanubeClient) RequestReply(
	ctx context.Context,
	requestTopic string,
	replyTopic string,
	payload []byte,
	attributes map[string]string,
	timeout time.Duration,
) (*proto.StreamMessage, error) {
	correlationID, err := randomCorrelationID()
	if err != nil {
		return nil, err
	}
	attrs := buildRequestReplyAttributes(attributes, correlationID, replyTopic)

	partitions, partErr := dc.lookupService.topicPartitions(ctx, dc.URI, replyTopic)
	if partErr != nil || len(partitions) == 0 {
		replyInit, err := dc.NewProducer().
			WithTopic(replyTopic).
			WithName("rr-reply-init-" + correlationID).
			Build()
		if err != nil {
			return nil, err
		}
		if err := replyInit.Create(ctx); err != nil {
			return nil, err
		}
		replyInit.Close()
	}

	replyConsumer, err := dc.NewConsumer().
		WithTopic(replyTopic).
		WithConsumerName("rr-consumer-" + correlationID).
		WithSubscription("rr-sub-" + correlationID).
		WithSubscriptionType(Exclusive).
		Build()
	if err != nil {
		return nil, err
	}
	if err := replyConsumer.Subscribe(ctx); err != nil {
		return nil, err
	}
	defer replyConsumer.Close()

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	msgChan, err := replyConsumer.Receive(waitCtx)
	if err != nil {
		return nil, err
	}

	producer, err := dc.NewProducer().
		WithTopic(requestTopic).
		WithName("rr-producer-" + correlationID).
		Build()
	if err != nil {
		return nil, err
	}
	if err := producer.Create(ctx); err != nil {
		return nil, err
	}
	defer producer.Close()

	if _, err := producer.Send(ctx, payload, attrs); err != nil {
		return nil, err
	}

	for {
		select {
		case msg, ok := <-msgChan:
			if !ok {
				if waitErr := waitCtx.Err(); waitErr != nil {
					return nil, unrecoverableError(fmt.Sprintf("request_reply timed out after %s waiting for correlation_id %s", timeout, correlationID))
				}
				return nil, unrecoverableError("request_reply: reply stream closed before matching response arrived")
			}
			if matchesCorrelationID(msg, correlationID) {
				return msg, nil
			}
		case <-waitCtx.Done():
			return nil, unrecoverableError(fmt.Sprintf("request_reply timed out after %s waiting for correlation_id %s", timeout, correlationID))
		}
	}
}

func randomCorrelationID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("failed to generate correlation id: %w", err)
	}
	return fmt.Sprintf("req-%016x", binary.BigEndian.Uint64(buf[:])), nil
}

func buildRequestReplyAttributes(attributes map[string]string, correlationID, replyTopic string) map[string]string {
	attrs := make(map[string]string, len(attributes)+2)
	for k, v := range attributes {
		attrs[k] = v
	}
	attrs[AttrCorrelationID] = correlationID
	attrs[AttrReplyTo] = replyTopic
	return attrs
}

func matchesCorrelationID(msg *proto.StreamMessage, expected string) bool {
	if msg == nil {
		return false
	}
	return msg.GetAttributes()[AttrCorrelationID] == expected
}

// DanubeClientBuilder is used for configuring and creating a DanubeClient instance.
type DanubeClientBuilder struct {
	URI               string
	connectionOptions ConnectionOptions
}

// ServiceURL sets the base URI for the Danube service in the builder.
func (b *DanubeClientBuilder) ServiceURL(url string) *DanubeClientBuilder {
	b.URI = url
	return b
}

// WithConnectionOptions sets connection settings for the client in the builder.
func (b *DanubeClientBuilder) WithConnectionOptions(options ConnectionOptions) *DanubeClientBuilder {
	b.connectionOptions = options
	return b
}

// WithDialOptions appends gRPC dial options to the connection options.
func (b *DanubeClientBuilder) WithDialOptions(options ...DialOption) *DanubeClientBuilder {
	b.connectionOptions.DialOptions = append(b.connectionOptions.DialOptions, options...)
	return b
}

// WithTLS enables TLS using a custom CA certificate.
func (b *DanubeClientBuilder) WithTLS(caCertPath string) (*DanubeClientBuilder, error) {
	caData, err := os.ReadFile(caCertPath)
	if err != nil {
		return b, err
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caData) {
		return b, fmt.Errorf("unable to parse CA certificate")
	}
	b.connectionOptions.TLSConfig = &tls.Config{RootCAs: caPool}
	b.connectionOptions.UseTLS = true
	return b, nil
}

// WithMTLS enables mutual TLS using CA, client certificate, and client key.
func (b *DanubeClientBuilder) WithMTLS(caCertPath, clientCertPath, clientKeyPath string) (*DanubeClientBuilder, error) {
	caData, err := os.ReadFile(caCertPath)
	if err != nil {
		return b, err
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caData) {
		return b, fmt.Errorf("unable to parse CA certificate")
	}

	certData, err := os.ReadFile(clientCertPath)
	if err != nil {
		return b, err
	}
	keyData, err := os.ReadFile(clientKeyPath)
	if err != nil {
		return b, err
	}

	clientCert, err := tls.X509KeyPair(certData, keyData)
	if err != nil {
		return b, err
	}

	b.connectionOptions.TLSConfig = &tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientCert},
	}
	b.connectionOptions.UseTLS = true
	return b, nil
}

// WithToken sets the authentication token (JWT) for the client.
//
// Use `danube auth token create` to generate a token.
// Automatically enables TLS. If no TLS config has been set via WithTLS() or
// WithMTLS(), a default TLS config using system root certificates is applied.
//
// For tokens that expire, consider WithTokenSupplier instead, which allows
// runtime token refresh.
func (b *DanubeClientBuilder) WithToken(token string) *DanubeClientBuilder {
	b.connectionOptions.Token = token
	if b.connectionOptions.TLSConfig == nil {
		b.connectionOptions.TLSConfig = &tls.Config{}
	}
	b.connectionOptions.UseTLS = true
	return b
}

// WithTokenSupplier sets a dynamic token supplier for the client.
//
// The supplier function is called on every gRPC request to obtain the current
// token, enabling runtime token refresh without restarting the client.
// Automatically enables TLS (same as WithToken).
func (b *DanubeClientBuilder) WithTokenSupplier(supplier func() string) *DanubeClientBuilder {
	b.connectionOptions.TokenSupplier = supplier
	if b.connectionOptions.TLSConfig == nil {
		b.connectionOptions.TLSConfig = &tls.Config{}
	}
	b.connectionOptions.UseTLS = true
	return b
}

// WithInternalBroker sets the internal broker identity header for broker-to-broker calls.
func (b *DanubeClientBuilder) WithInternalBroker(brokerName string) *DanubeClientBuilder {
	b.connectionOptions.InternalBroker = brokerName
	return b
}

// Build constructs and returns a DanubeClient instance based on the configuration specified in the builder.
func (b *DanubeClientBuilder) Build() (*DanubeClient, error) {
	return newDanubeClient(*b)
}
