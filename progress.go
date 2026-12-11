package main

// Progress monitor: one in-place status line rendered once per second from atomic
// counters fed by the download workers (no disk scanning).

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type progress struct {
	totalFiles   int64
	totalSize    int64
	doneFiles    atomic.Int64
	doneBytes    atomic.Int64
	resumedBytes atomic.Int64 // bytes already on disk from earlier runs; excluded from speed
	prevBytes    atomic.Int64
	prevResumed  atomic.Int64
	prevTime     atomic.Int64
	stop         chan struct{}
	stopOnce     sync.Once
	wg           sync.WaitGroup
}

func newProgress(totalFiles, totalSize int64) *progress {
	return &progress{
		totalFiles: totalFiles,
		totalSize:  totalSize,
		stop:       make(chan struct{}),
	}
}

func (p *progress) start() {
	p.prevTime.Store(time.Now().Unix())
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-p.stop:
				return
			case <-ticker.C:
				p.render()
			}
		}
	}()
}

func (p *progress) stopMonitor() {
	p.stopOnce.Do(func() { close(p.stop) })
	p.wg.Wait()
	fmt.Print("\r\033[K") // clear the live line; the final status takes its spot
}

// doneFile credits a fully completed file (written by this run).
func (p *progress) doneFile(size int64) {
	p.doneFiles.Add(1)
	p.doneBytes.Add(size)
}

// creditFile credits a file that was already complete before this run started.
func (p *progress) creditFile(size int64) {
	p.doneFiles.Add(1)
	p.doneBytes.Add(size)
	p.resumedBytes.Add(size)
}

// credit records already-on-disk bytes from a resumed segment; they count toward
// progress but never toward speed.
func (p *progress) credit(n int64) {
	p.doneBytes.Add(n)
	p.resumedBytes.Add(n)
}

// addBytes credits bytes written by this run.
func (p *progress) addBytes(n int64) {
	p.doneBytes.Add(n)
}

// rateSince returns bytes/sec written by this run, excluding resumed bytes credited
// at startup (otherwise a resume would show a fake throughput spike).
func rateSince(now, resumed, prevNow, prevResumed, dt int64) int64 {
	if dt < 1 {
		dt = 1
	}
	eff := (now - resumed) - (prevNow - prevResumed)
	if eff < 0 {
		eff = 0
	}
	return eff / dt
}

func (p *progress) render() {
	now := p.doneBytes.Load()
	resumed := p.resumedBytes.Load()
	nowT := time.Now().Unix()
	dt := nowT - p.prevTime.Swap(nowT)
	sp := rateSince(now, resumed, p.prevBytes.Swap(now), p.prevResumed.Swap(resumed), dt)
	pct := int64(0)
	if p.totalSize > 0 {
		pct = now * 100 / p.totalSize
		if pct > 100 {
			pct = 100
		}
	}
	// ETA only once speed is meaningful; clamp absurd early estimates to keep it tidy.
	eta := "--:--"
	if remain := p.totalSize - now; sp > 0 && remain > 0 {
		if e := remain / sp; e < 360000 {
			eta = fmt.Sprintf("%02d:%02d", e/60, e%60)
		}
	}
	fmt.Printf("\r\033[K%s[%3d%%]%s %*d/%d files | %9s/%9s | %9s/s | ETA %s",
		colorGreen, pct, colorNC,
		len(strconv.FormatInt(p.totalFiles, 10)), p.doneFiles.Load(), p.totalFiles,
		human(now), human(p.totalSize), human(sp), eta)
}
