package danube

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/danube-messaging/danube-go/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetryManagerDefaultsAndBackoff(t *testing.T) {
	rm := newRetryManager(0, 0, 0)
	if rm.maxRetriesValue() != defaultMaxRetries {
		t.Fatalf("expected default maxRetries %d, got %d", defaultMaxRetries, rm.maxRetriesValue())
	}

	rmCustom := newRetryManager(3, 100, 300)
	for attempt := 0; attempt < 6; attempt++ {
		d := rmCustom.calculateBackoff(attempt)
		if d < 50*time.Millisecond || d > 300*time.Millisecond {
			t.Fatalf("attempt %d backoff %v out of expected [50ms, 300ms]", attempt, d)
		}
	}

	// Verify exponential growth before cap
	rmWide := newRetryManager(5, 100, 10000)
	d0 := rmWide.calculateBackoff(0) // [50ms, 100ms]
	d2 := rmWide.calculateBackoff(2) // [200ms, 400ms]
	if d0 > 100*time.Millisecond {
		t.Fatalf("attempt 0 expected <= 100ms, got %v", d0)
	}
	if d2 < 200*time.Millisecond || d2 > 400*time.Millisecond {
		t.Fatalf("attempt 2 expected in [200ms, 400ms], got %v", d2)
	}
}

func TestRetryManagerIsRetryableAndSleepWithContext(t *testing.T) {
	rm := newRetryManager(3, 10, 50)
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		if !rm.isRetryable(status.Error(code, "transient")) {
			t.Fatalf("expected %v to be retryable", code)
		}
	}
	for _, code := range []codes.Code{codes.InvalidArgument, codes.FailedPrecondition, codes.PermissionDenied} {
		if rm.isRetryable(status.Error(code, "fatal")) {
			t.Fatalf("expected %v not to be retryable", code)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sleepWithContext(ctx, 5*time.Second); err == nil {
		t.Fatal("expected sleepWithContext to return error on cancelled context")
	}
}

func TestMessageRouterConcurrentRoundRobinAndKeyRoute(t *testing.T) {
	router := newMessageRouter(4)
	const workers = 8
	const perWorker = 200
	counts := make([]atomic.Int64, 4)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				p := router.roundRobin()
				if p < 0 || p >= 4 {
					t.Errorf("partition out of range: %d", p)
					return
				}
				counts[p].Add(1)
			}
		}()
	}
	wg.Wait()

	for p := 0; p < 4; p++ {
		if got := counts[p].Load(); got != workers*perWorker/4 {
			t.Fatalf("partition %d count = %d, want %d", p, got, workers*perWorker/4)
		}
	}

	// Deterministic key routing
	p1 := router.keyRoute("order-42")
	p2 := router.keyRoute("order-42")
	if p1 != p2 {
		t.Fatalf("keyRoute not deterministic: %d != %d", p1, p2)
	}
}

func TestRequestReplyAttributesAndCorrelationMatching(t *testing.T) {
	attrs := buildRequestReplyAttributes(map[string]string{"trace": "t-1"}, "corr-123", "/default/replies")
	if attrs["trace"] != "t-1" || attrs[AttrCorrelationID] != "corr-123" || attrs[AttrReplyTo] != "/default/replies" {
		t.Fatalf("unexpected attributes: %#v", attrs)
	}

	msg := &proto.StreamMessage{Attributes: attrs}
	if !matchesCorrelationID(msg, "corr-123") {
		t.Fatal("expected correlation id to match")
	}
	if matchesCorrelationID(msg, "other") {
		t.Fatal("expected mismatched correlation id to return false")
	}
	if matchesCorrelationID(nil, "corr-123") {
		t.Fatal("expected nil message not to match")
	}
}

func TestBuildersValidationAndDefaults(t *testing.T) {
	client, err := NewClient().ServiceURL("http://127.0.0.1:6650").WithInternalBroker("edge-1").Build()
	if err != nil {
		t.Fatalf("client build failed: %v", err)
	}
	defer client.Close()

	if client.connectionManager.connectionOptions.InternalBroker != "edge-1" {
		t.Fatalf("expected internal broker edge-1, got %q", client.connectionManager.connectionOptions.InternalBroker)
	}

	if _, err := client.NewProducer().WithTopic("/default/t").WithName("p").WithPartitions(-1).Build(); err == nil {
		t.Fatal("expected error for negative partitions")
	}

	prod, err := client.NewProducer().WithTopic("/default/t").WithName("p").WithReliableDispatch().Build()
	if err != nil {
		t.Fatalf("producer build failed: %v", err)
	}
	if prod.dispatch_strategy.toProtoDispatchStrategy() != proto.DispatchStrategy_Reliable {
		t.Fatalf("expected Reliable dispatch strategy")
	}

	cons, err := client.NewConsumer().
		WithTopic("/default/t").
		WithConsumerName("c").
		WithSubscription("sub").
		WithInitialPosition(InitialPositionEarliest).
		Build()
	if err != nil {
		t.Fatalf("consumer build failed: %v", err)
	}
	if cons.initialPosition != InitialPositionEarliest || cons.initialPosition.toProto() != proto.ConsumerRequest_Earliest {
		t.Fatalf("expected InitialPositionEarliest")
	}
}

type mockHealthCheckServer struct {
	proto.UnimplementedHealthCheckServer
	calls  atomic.Int32
	action func(call int32) (*proto.HealthCheckResponse, error)
}

func (m *mockHealthCheckServer) HealthCheck(ctx context.Context, req *proto.HealthCheckRequest) (*proto.HealthCheckResponse, error) {
	n := m.calls.Add(1)
	return m.action(n)
}

func TestHealthCheckSurvivesTransientErrorAndCancelsCleanly(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	mockHC := &mockHealthCheckServer{
		action: func(call int32) (*proto.HealthCheckResponse, error) {
			if call == 1 {
				return nil, status.Error(codes.Unavailable, "transient")
			}
			return &proto.HealthCheckResponse{Status: proto.HealthCheckResponse_OK}, nil
		},
	}
	proto.RegisterHealthCheckServer(srv, mockHC)
	go srv.Serve(lis)
	defer srv.Stop()

	client, err := NewClient().ServiceURL("http://" + lis.Addr().String()).Build()
	if err != nil {
		t.Fatalf("client build failed: %v", err)
	}
	defer client.Close()

	stopSignal := &atomic.Bool{}
	cancel, err := client.healthCheckService.startHealthCheck(
		client.URI,
		client.URI,
		false,
		proto.HealthCheckRequest_Consumer,
		42,
		stopSignal,
	)
	if err != nil {
		t.Fatalf("startHealthCheck failed: %v", err)
	}

	// Cancelling immediately should leave stopSignal false and prevent extra calls
	time.Sleep(150 * time.Millisecond)
	cancel()
	if stopSignal.Load() {
		t.Fatal("stopSignal should remain false when only transient error occurred")
	}
	if mockHC.calls.Load() != 1 {
		t.Fatalf("expected 1 health check call, got %d", mockHC.calls.Load())
	}
}

