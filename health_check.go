package danube

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/danube-messaging/danube-go/proto"
)

const healthCheckInterval = 5 * time.Second
const healthCheckCallTimeout = 5 * time.Second

type healthCheckService struct {
	cnxManager  *connectionManager
	authService *authService
	requestID   atomic.Uint64
}

func newHealthCheckService(cnxManager *connectionManager, authService *authService) *healthCheckService {
	return &healthCheckService{
		cnxManager:  cnxManager,
		authService: authService,
		requestID:   atomic.Uint64{},
	}
}

// startHealthCheck launches a background health-check loop for a producer or consumer
// registration and returns a cancel function to stop it when the registration is
// replaced or closed.
func (hcs *healthCheckService) startHealthCheck(
	connectURL string,
	brokerAddr string,
	proxy bool,
	clientType proto.HealthCheckRequest_ClientType,
	clientID uint64,
	stopSignal *atomic.Bool,
) (context.CancelFunc, error) {
	conn, err := hcs.cnxManager.getConnection(brokerAddr, connectURL)
	if err != nil {
		return nil, err
	}

	hcCtx, cancel := context.WithCancel(context.Background())
	client := proto.NewHealthCheckClient(conn.grpcConn)

	go func() {
		for {
			if hcCtx.Err() != nil || stopSignal.Load() {
				return
			}

			// Transient RPC errors must not kill the health-check loop; the broker
			// answers ClientStatus_CLOSE once it no longer tracks this client ID.
			_ = hcs.pingOnce(hcCtx, client, clientType, clientID, stopSignal, connectURL, brokerAddr, proxy)

			if hcCtx.Err() != nil || stopSignal.Load() {
				return
			}

			timer := time.NewTimer(healthCheckInterval)
			select {
			case <-hcCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()

	return cancel, nil
}

func (hcs *healthCheckService) pingOnce(
	parentCtx context.Context,
	client proto.HealthCheckClient,
	clientType proto.HealthCheckRequest_ClientType,
	clientID uint64,
	stopSignal *atomic.Bool,
	connectURL string,
	brokerAddr string,
	proxy bool,
) error {
	callCtx, cancel := context.WithTimeout(parentCtx, healthCheckCallTimeout)
	defer cancel()

	healthRequest := &proto.HealthCheckRequest{
		RequestId: hcs.requestID.Add(1),
		Client:    clientType,
		Id:        clientID,
	}

	ctxWithAuth, err := hcs.authService.attachTokenIfNeeded(callCtx, connectURL)
	if err != nil {
		return err
	}
	ctxWithProxy := insertProxyHeader(ctxWithAuth, brokerAddr, proxy)

	response, err := client.HealthCheck(ctxWithProxy, healthRequest)
	if err != nil {
		return err
	}

	if response.GetStatus() == proto.HealthCheckResponse_CLOSE {
		stopSignal.Store(true)
	}
	return nil
}
