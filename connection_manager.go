package danube

import (
	"crypto/tls"
	"errors"
	"sync"
)

// BrokerAddress holds resolved routing information for a broker owning a topic.
type BrokerAddress struct {
	// ConnectURL is the address used to establish the gRPC connection (may be a proxy).
	ConnectURL string
	// BrokerURL is the internal broker identity address (used for x-danube-broker-url).
	BrokerURL string
	// Proxy is true when ConnectURL points to a proxy rather than directly to the broker.
	Proxy bool
}

type connectionStatus struct {
	Connected    *rpcConnection
	Disconnected bool
}

// TokenSupplier is a function that returns a token string, called on every request.
// This enables dynamic token refresh (e.g., reading from a file that is
// periodically updated by infrastructure like K8s projected volumes).
type TokenSupplier func() string

// ConnectionOptions configures how the client connects to the broker.
type ConnectionOptions struct {
	DialOptions    []DialOption  // Optional gRPC dial options.
	TLSConfig      *tls.Config   // TLS configuration (required when UseTLS is true).
	UseTLS         bool          // Enable TLS/mTLS for the connection.
	Token          string        // Static JWT token for authentication.
	TokenSupplier  TokenSupplier // Dynamic token supplier called per-request.
	InternalBroker string        // Broker-internal identity header (broker-to-broker only).
}

// resolveToken returns the current token. If a supplier is set, it calls
// the supplier to get a fresh token (enabling runtime rotation). Otherwise
// falls back to the static token.
func (opts *ConnectionOptions) resolveToken() string {
	if opts.TokenSupplier != nil {
		return opts.TokenSupplier()
	}
	return opts.Token
}

type connectionManager struct {
	connections       map[BrokerAddress]*connectionStatus
	connectionOptions ConnectionOptions
	connectionsMutex  sync.Mutex
}

// newConnectionManager creates a new connectionManager.
func newConnectionManager(options ConnectionOptions) *connectionManager {
	return &connectionManager{
		connections:       make(map[BrokerAddress]*connectionStatus),
		connectionOptions: options,
	}
}

func (cm *connectionManager) getConnection(brokerURL, connectURL string) (*rpcConnection, error) {
	cm.connectionsMutex.Lock()
	defer cm.connectionsMutex.Unlock()

	proxy := brokerURL != connectURL
	broker := BrokerAddress{
		ConnectURL: connectURL,
		BrokerURL:  brokerURL,
		Proxy:      proxy,
	}

	status, exists := cm.connections[broker]
	if exists && status.Connected != nil {
		return status.Connected, nil
	}

	rpcConn, err := newRpcConnection(connectURL, cm.connectionOptions)
	if err != nil {
		return nil, err
	}

	if !exists {
		cm.connections[broker] = &connectionStatus{}
	}
	cm.connections[broker].Connected = rpcConn
	return rpcConn, nil
}

func (cm *connectionManager) close() error {
	cm.connectionsMutex.Lock()
	defer cm.connectionsMutex.Unlock()

	var errs []error
	for key, st := range cm.connections {
		if st != nil && st.Connected != nil && st.Connected.grpcConn != nil {
			if err := st.Connected.grpcConn.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		delete(cm.connections, key)
	}
	return errors.Join(errs...)
}
