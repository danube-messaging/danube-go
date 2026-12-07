package danube

import (
	"context"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultMaxRetries    = 5
	defaultBaseBackoffMs = 200
	defaultMaxBackoffMs  = 5000
)

type retryManager struct {
	maxRetries    int
	baseBackoffMs int64
	maxBackoffMs  int64
}

func newRetryManager(maxRetries int, baseBackoffMs int64, maxBackoffMs int64) retryManager {
	if maxRetries <= 0 {
		maxRetries = defaultMaxRetries
	}
	if baseBackoffMs <= 0 {
		baseBackoffMs = defaultBaseBackoffMs
	}
	if maxBackoffMs <= 0 {
		maxBackoffMs = defaultMaxBackoffMs
	}
	return retryManager{
		maxRetries:    maxRetries,
		baseBackoffMs: baseBackoffMs,
		maxBackoffMs:  maxBackoffMs,
	}
}

func (rm retryManager) maxRetriesValue() int {
	return rm.maxRetries
}

func (rm retryManager) isRetryable(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

// insertProxyHeader returns a context with the x-danube-broker-url metadata header
// when proxy mode is active. The proxy uses this header to route the gRPC call
// to the correct backend broker.
func insertProxyHeader(ctx context.Context, brokerURL string, proxy bool) context.Context {
	if proxy {
		return metadata.AppendToOutgoingContext(ctx, "x-danube-broker-url", brokerURL)
	}
	return ctx
}

// calculateBackoff computes exponential backoff with 50-100% jitter, capped at maxBackoffMs.
func (rm retryManager) calculateBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	shift := attempt
	if shift > 16 {
		shift = 16
	}
	exp := rm.baseBackoffMs * (1 << uint(shift))
	if exp <= 0 || exp > rm.maxBackoffMs {
		exp = rm.maxBackoffMs
	}
	minBackoff := exp / 2
	if minBackoff <= 0 {
		minBackoff = 1
	}
	jitter := rand.Int64N(exp-minBackoff+1) + minBackoff
	return time.Duration(jitter) * time.Millisecond
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
