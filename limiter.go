package main

// Token-bucket rate limiter: one instance shared by every segment reader caps the TOTAL
// download speed across all connections and files (aria2 --max-overall-download-limit
// semantics). Standard library only.

import (
	"context"
	"io"
	"math"
	"sync"
	"time"
)

type limiter struct {
	rate   float64 // bytes per second; <= 0 means unlimited
	burst  float64 // bucket capacity in bytes
	tokens float64
	last   time.Time
	mu     sync.Mutex
}

func newLimiter(bytesPerSec int64) *limiter {
	if bytesPerSec <= 0 {
		return &limiter{rate: -1, burst: 256 << 10, tokens: 256 << 10, last: time.Now()}
	}
	return &limiter{
		rate:   float64(bytesPerSec),
		burst:  256 << 10,
		tokens: 256 << 10,
		last:   time.Now(),
	}
}

// Wait blocks until n bytes may be consumed, or ctx is cancelled.
func (l *limiter) Wait(ctx context.Context, n int64) error {
	if l == nil || l.rate <= 0 {
		return nil
	}
	fn := float64(n)
	for {
		l.mu.Lock()
		now := time.Now()
		l.tokens = math.Min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
		l.last = now
		if l.tokens >= fn {
			l.tokens -= fn
			l.mu.Unlock()
			return nil
		}
		need := time.Duration((fn - l.tokens) / l.rate * float64(time.Second))
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(need):
		}
	}
}

// limitedReader wraps a body reader so reads are charged to the limiter in small chunks,
// keeping the throttle smooth without per-byte overhead.
type limitedReader struct {
	r   io.Reader
	lim *limiter
	ctx context.Context
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.lim != nil && len(p) > readChunk {
		p = p[:readChunk]
	}
	n, err := l.r.Read(p)
	if n > 0 && l.lim != nil {
		if werr := l.lim.Wait(l.ctx, int64(n)); werr != nil {
			return n, werr
		}
	}
	return n, err
}
