package main

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

// chunkReader is an io.Reader that hands out fixed-size chunks until exhausted.
type chunkReader struct {
	left  int64
	chunk int
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.EOF
	}
	if len(p) > r.chunk {
		p = p[:r.chunk]
	}
	n := min(int64(len(p)), r.left)
	for i := range p[:n] {
		p[i] = 'x'
	}
	r.left -= n
	return int(n), nil
}

func TestLimiterThrottles(t *testing.T) {
	// 1MB/s cap over 1.5MB: the 256KB burst is free, so expect >= (1.5M-256K)/1M ≈ 1.24s.
	lim := newLimiter(1_000_000)
	r := &limitedReader{r: &chunkReader{left: 1_500_000, chunk: readChunk}, lim: lim, ctx: context.Background()}
	start := time.Now()
	n, err := io.Copy(io.Discard, r)
	elapsed := time.Since(start)
	if err != nil || n != 1_500_000 {
		t.Fatalf("copied %d bytes, err %v", n, err)
	}
	if elapsed < 1_000*time.Millisecond {
		t.Fatalf("throttle too fast: %v for 1.5MB at 1MB/s", elapsed)
	}
	if elapsed > 4*time.Second {
		t.Fatalf("throttle too slow: %v for 1.5MB at 1MB/s", elapsed)
	}
}

func TestLimiterConcurrentSharesOneBudget(t *testing.T) {
	// Four readers over 2MB total on a 2MB/s cap must still take >= ~0.9s (minus burst).
	lim := newLimiter(2_000_000)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := &limitedReader{r: &chunkReader{left: 512_000, chunk: readChunk}, lim: lim, ctx: context.Background()}
			if _, err := io.Copy(io.Discard, r); err != nil {
				t.Errorf("read: %v", err)
			}
		}()
	}
	start := time.Now()
	wg.Wait()
	elapsed := time.Since(start)
	if elapsed < 600*time.Millisecond {
		t.Fatalf("concurrent throttle too fast: %v for 2MB at 2MB/s", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("concurrent throttle too slow: %v", elapsed)
	}
}

func TestLimiterUnlimited(t *testing.T) {
	lim := newLimiter(0)
	done := make(chan struct{})
	go func() {
		_ = lim.Wait(context.Background(), 1<<30) // would block forever if rate applied
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("unlimited limiter blocked")
	}
}

func TestLimiterWaitRespectsContext(t *testing.T) {
	lim := newLimiter(100) // very slow: any real consumption blocks
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := lim.Wait(ctx, 1<<20); err == nil {
		t.Fatal("expected context error")
	}
}
