package main

// Download engine: per-file resolve (identity + signed CDN URL), sparse .part file with a
// JSON sidecar tracking segment progress, parallel segment workers, retry with backoff,
// 429 pause, stall watchdog, and one global token-bucket rate limiter.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	segSize       = 32 << 20 // segments larger than this are split; fast connections steal work
	singleFileMax = 16 << 20 // files up to this size download as one segment
	saveInterval  = 8 << 20  // persist the sidecar every this many bytes per file
	stallTimeout  = 30 * time.Second
	readChunk     = 32 << 10 // rate limiter granularity
	maxAttempts   = 10
)

// Retry classifiers.
var (
	errURLExpired = errors.New("CDN URL expired")       // re-resolve and retry at once
	errServerBusy = errors.New("server busy")           // waitPause honors Retry-After/backoff
	errStall      = errors.New("stalled")               // idle watchdog fired; retry promptly
	errChanged    = errors.New("file changed upstream") // identity/size drift; fail fast, re-run
)

const sidecarVersion = 1

type fileInfo struct {
	commit string
	etag   string
	size   int64
	url    string // CDN URL, or the resolve URL when served directly
	auth   bool   // send the Bearer header on segment requests (same-host case)
}

// segTarget wraps the per-file resolve result; segment workers share it and may replace
// it when a signed URL expires, so all access is mutex-guarded.
type segTarget struct {
	mu   sync.Mutex
	info fileInfo
}

func (t *segTarget) get() fileInfo {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.info
}

func (t *segTarget) set(i fileInfo) {
	t.mu.Lock()
	t.info = i
	t.mu.Unlock()
}

type segState struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"` // inclusive
	Done  int64 `json:"done"`
}

type sidecar struct {
	Version int        `json:"v"`
	Commit  string     `json:"commit"`
	Etag    string     `json:"etag"`
	Size    int64      `json:"size"`
	Segs    []segState `json:"segs"`
}

type downloader struct {
	opts       *options
	client     *client
	localDir   string
	limit      *limiter
	http       *http.Client // segment GETs: HTTP/1.1, follows redirects
	headHTTP   *http.Client // resolve: stops at the first response (the redirect)
	manifest   *manifest
	progress   *progress
	sem        chan struct{} // -j file semaphore
	pauseUntil atomic.Int64
}

func newDownloader(o *options, c *client, localDir string, limitBytes int64, m *manifest) *downloader {
	tr := &http.Transport{
		MaxIdleConns:          o.concurrent*o.threads + 16,
		MaxConnsPerHost:       o.concurrent*o.threads + 16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		// HTTP/1.1 only: HTTP/2 would multiplex all segments onto one TCP connection,
		// defeating per-segment parallelism and retry isolation.
		TLSClientConfig: &tls.Config{NextProtos: []string{"http/1.1"}},
	}
	return &downloader{
		opts:     o,
		client:   c,
		localDir: localDir,
		limit:    newLimiter(limitBytes),
		http:     &http.Client{Transport: tr},
		headHTTP: &http.Client{
			Transport:     tr,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		manifest: m,
		progress: newProgress(int64(m.TotalFiles), m.TotalSize),
	}
}

func (d *downloader) finalPath(rel string) string {
	return filepath.Join(d.localDir, filepath.FromSlash(rel))
}

// resolveURL builds the /resolve/ download URL for a repo file, escaping every path
// segment (file names may contain spaces or unicode).
func (d *downloader) resolveURL(path string) string {
	parts := strings.Split(d.opts.revision, "/")
	parts = append(parts, strings.Split(path, "/")...)
	escaped := make([]string, len(parts))
	for i, p := range parts {
		escaped[i] = url.PathEscape(p)
	}
	return d.opts.endpoint + "/" + escapeRepo(d.opts.repoID) + "/resolve/" + strings.Join(escaped, "/")
}

// resolve performs a 1-byte ranged GET that stops at the first response, collecting the
// file identity (commit/etag/size) and the CDN location when the file redirects.
func (d *downloader) resolve(ctx context.Context, f manifestFile) (*fileInfo, error) {
	u := d.resolveURL(f.Path)
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", "bytes=0-0")
	if d.opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.opts.token)
	}
	resp, err := d.headHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	info := &fileInfo{
		commit: resp.Header.Get("X-Repo-Commit"),
		etag:   resp.Header.Get("X-Linked-Etag"),
		size:   f.Size,
		url:    u,
		auth:   true,
	}
	if info.etag == "" {
		info.etag = resp.Header.Get("ETag")
	}
	if s := resp.Header.Get("X-Linked-Size"); s != "" {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			info.size = n
		}
	} else if cr := resp.Header.Get("Content-Range"); cr != "" {
		if _, rest, ok := strings.Cut(cr, "/"); ok {
			if n, err := strconv.ParseInt(rest, 10, 64); err == nil {
				info.size = n
			}
		}
	}
	switch resp.StatusCode {
	case 200, 206:
		return info, nil
	case 301, 302, 307, 308:
		loc := resp.Header.Get("Location")
		if loc == "" {
			return nil, fmt.Errorf("resolve %s: HTTP %d without Location", f.Path, resp.StatusCode)
		}
		parsed, err := resp.Request.URL.Parse(loc)
		if err != nil {
			return nil, fmt.Errorf("resolve %s: bad Location %q", f.Path, loc)
		}
		info.url = parsed.String()
		info.auth = false // signed/CDN URL: never send repo credentials there
		return info, nil
	case 401, 403:
		return nil, fmt.Errorf("access denied for %s (HTTP %d); check --hf_username/--hf_token", f.Path, resp.StatusCode)
	default:
		return nil, fmt.Errorf("resolve %s: HTTP %d", f.Path, resp.StatusCode)
	}
}

// fileStore owns the .part file and its sidecar; all segment mutations go through it.
type fileStore struct {
	mu        sync.Mutex
	part      *os.File
	side      *sidecar
	partPath  string
	sidePath  string
	sinceSave int64
}

func openFileStore(partPath, sidePath string, info *fileInfo, segs []segState) (*fileStore, error) {
	sc := loadSidecar(sidePath, info, segs)
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || st.Size() != info.size {
		if err := f.Truncate(info.size); err != nil { // sparse preallocation
			f.Close()
			return nil, err
		}
	}
	return &fileStore{part: f, side: sc, partPath: partPath, sidePath: sidePath}, nil
}

// loadSidecar resumes the stored segment state only when its identity (commit/etag/size)
// and segment layout still match; anything else starts a fresh download.
func loadSidecar(sidePath string, info *fileInfo, segs []segState) *sidecar {
	data, err := os.ReadFile(sidePath)
	if err == nil {
		var loaded sidecar
		if json.Unmarshal(data, &loaded) == nil && loaded.Version == sidecarVersion &&
			loaded.Commit == info.commit && loaded.Etag == info.etag && loaded.Size == info.size &&
			len(loaded.Segs) == len(segs) {
			same := true
			for i := range segs {
				l := loaded.Segs[i]
				if l.Start != segs[i].Start || l.End != segs[i].End ||
					l.Done < 0 || l.Done > segs[i].End-segs[i].Start+1 {
					same = false
					break
				}
			}
			if same {
				return &loaded
			}
		}
	}
	return &sidecar{Version: sidecarVersion, Commit: info.commit, Etag: info.etag, Size: info.size, Segs: segs}
}

func (s *fileStore) addDone(idx int, n int64) {
	s.mu.Lock()
	s.side.Segs[idx].Done += n
	s.sinceSave += n
	s.mu.Unlock()
}

// maybeSave persists data-then-sidecar (tmp file + rename); the order matters so a crash
// can never leave the sidecar claiming bytes that are not on disk.
func (s *fileStore) maybeSave(force bool) error {
	s.mu.Lock()
	if !force && s.sinceSave < saveInterval {
		s.mu.Unlock()
		return nil
	}
	data, err := json.Marshal(s.side)
	s.sinceSave = 0
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if err := s.part.Sync(); err != nil {
		return err
	}
	tmp := s.sidePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.sidePath)
}

func (s *fileStore) close() error {
	if s.part == nil {
		return nil
	}
	err := s.part.Close()
	s.part = nil
	return err
}

// computeSegments splits a file size into inclusive [start,end] ranges.
func computeSegments(size int64) []segState {
	if size <= singleFileMax {
		return []segState{{Start: 0, End: size - 1}}
	}
	var segs []segState
	for s := int64(0); s < size; s += segSize {
		e := s + segSize - 1
		if e >= size {
			e = size - 1
		}
		segs = append(segs, segState{Start: s, End: e})
	}
	return segs
}

// downloadFile fetches one manifest file: fast-path completed files, else resolve,
// open/resume the .part store, run segment workers, then verify and rename.
func (d *downloader) downloadFile(ctx context.Context, f manifestFile) error {
	final := d.finalPath(f.Path)
	if st, err := os.Stat(final); err == nil {
		if st.Size() == f.Size {
			return nil // already credited in the diff pass
		}
		os.Remove(final) // wrong-size copy cannot be resumed in place
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return err
	}

	info, err := d.resolve(ctx, f)
	if err != nil {
		return err
	}
	if info.size != f.Size {
		d.client.patchSize(f.Path, info.size) // upstream changed; heal the manifest
		f.Size = info.size
	}

	partPath := final + ".part"
	sidePath := final + ".part.json"
	store, err := openFileStore(partPath, sidePath, info, computeSegments(info.size))
	if err != nil {
		return err
	}
	defer store.close()

	for _, sg := range store.side.Segs { // credit bytes already on disk (not this run's throughput)
		d.progress.credit(sg.Done)
	}

	pending := []int{}
	for i, sg := range store.side.Segs {
		if sg.Done < sg.End-sg.Start+1 {
			pending = append(pending, i)
		}
	}
	if len(pending) == 0 {
		return d.finalize(store, final, info.size)
	}

	target := &segTarget{info: *info}
	fctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := make(chan int, len(pending))
	for _, i := range pending {
		queue <- i
	}
	close(queue)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	workers := d.opts.threads
	if workers > len(pending) {
		workers = len(pending)
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range queue {
				if err := d.fetchSeg(fctx, store, &f, idx, target); err != nil {
					if fctx.Err() == nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("%s: %w", f.Path, err)
						}
						mu.Unlock()
						cancel() // stop this file's other segments; other files continue
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if fctx.Err() != nil {
		return fctx.Err()
	}
	return d.finalize(store, final, info.size)
}

// finalize syncs and persists the last state, verifies the full size, and promotes
// .part to its final name.
func (d *downloader) finalize(store *fileStore, final string, size int64) error {
	if err := store.maybeSave(true); err != nil {
		return err
	}
	if err := store.close(); err != nil {
		return err
	}
	st, err := os.Stat(store.partPath)
	if err != nil || st.Size() != size {
		got := int64(-1)
		if err == nil {
			got = st.Size()
		}
		return fmt.Errorf("incomplete (%d/%d bytes)", got, size)
	}
	if err := os.Rename(store.partPath, final); err != nil {
		return err
	}
	os.Remove(store.sidePath)
	os.Remove(store.sidePath + ".tmp")
	d.progress.doneFile(size)
	return nil
}

// fetchSeg downloads one segment with retries: re-resolves expired CDN URLs, lets the
// global pause absorb 429/5xx Retry-After waits, and backs off with jitter otherwise.
func (d *downloader) fetchSeg(ctx context.Context, store *fileStore, f *manifestFile, idx int, target *segTarget) error {
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := d.waitPause(ctx); err != nil {
			return err
		}
		seg := store.side.Segs[idx]
		off := seg.Start + seg.Done
		if off > seg.End {
			return nil // completed by a previous attempt
		}
		lastErr = d.fetchOnce(ctx, store, f, idx, off, seg.End, target)
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(lastErr, errChanged) {
			return lastErr // fail fast; the next run re-resolves from scratch
		}
		if attempt == maxAttempts-1 {
			break
		}
		switch {
		case errors.Is(lastErr, errURLExpired):
			// Fresh URL already resolved by fetchOnce; retry immediately, no backoff.
		case errors.Is(lastErr, errServerBusy):
			continue // waitPause at the loop top absorbs the Retry-After pause
		default:
			wait := backoffSeconds(attempt)
			if err := sleepCtx(ctx, time.Duration(wait)*time.Second); err != nil {
				return err
			}
		}
	}
	return fmt.Errorf("%w after %d attempts", lastErr, maxAttempts)
}

func (d *downloader) fetchOnce(ctx context.Context, store *fileStore, f *manifestFile, idx int, off, end int64, target *segTarget) error {
	info := target.get()
	req, err := http.NewRequestWithContext(ctx, "GET", info.url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, end))
	if info.auth && d.opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.opts.token)
	}
	resp, err := d.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == 206:
		if err := verifyContentRange(resp.Header.Get("Content-Range"), off, store.side.Size); err != nil {
			return err
		}
		return d.streamSeg(ctx, store, idx, off, io.LimitReader(resp.Body, end-off+1))
	case resp.StatusCode == 200:
		// Server ignored Range: skip to the segment start, then stream the segment slice.
		if _, err := io.CopyN(io.Discard, resp.Body, off); err != nil {
			return err
		}
		return d.streamSeg(ctx, store, idx, off, io.LimitReader(resp.Body, end-off+1))
	case resp.StatusCode == 403 || resp.StatusCode == 400 || resp.StatusCode == 410 || resp.StatusCode == 416:
		newInfo, rerr := d.resolve(ctx, *f)
		if rerr != nil {
			return rerr
		}
		cur := target.get()
		if newInfo.commit != cur.commit || newInfo.etag != cur.etag || newInfo.size != cur.size {
			return fmt.Errorf("%w (%s)", errChanged, f.Path)
		}
		target.set(*newInfo)
		return errURLExpired
	case resp.StatusCode == 429 || resp.StatusCode >= 500:
		wait := retryAfterSeconds(resp.Header.Get("Retry-After"))
		if wait <= 0 {
			wait = 5
		}
		d.extendPause(wait)
		return errServerBusy
	default:
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
}

// verifyContentRange checks that a 206 response covers exactly the requested offset and
// the expected total size (guards against silent range confusion or server-side drift).
func verifyContentRange(cr string, off, size int64) error {
	rest, ok := strings.CutPrefix(cr, "bytes ")
	if !ok {
		return nil
	}
	dash := strings.Index(rest, "-")
	slash := strings.LastIndex(rest, "/")
	if dash < 0 || slash < dash {
		return nil
	}
	start, err1 := strconv.ParseInt(rest[:dash], 10, 64)
	total, err2 := strconv.ParseInt(rest[slash+1:], 10, 64)
	if err1 != nil || err2 != nil {
		return nil
	}
	if start != off {
		return fmt.Errorf("server returned range starting at %d, wanted %d", start, off)
	}
	if total != size {
		return fmt.Errorf("%w: server size %d, expected %d", errChanged, total, size)
	}
	return nil
}

// streamSeg writes the response body into the .part file at the segment offset, feeding
// the global rate limiter, the progress counters, and the periodic sidecar save. A 30s
// idle watchdog cancels stalled reads so they can be retried.
func (d *downloader) streamSeg(ctx context.Context, store *fileStore, idx int, off int64, body io.Reader) error {
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchdog := time.AfterFunc(stallTimeout, cancel)
	defer watchdog.Stop()

	r := &limitedReader{r: body, lim: d.limit, ctx: reqCtx}
	buf := make([]byte, 256<<10)
	var total int64
	for {
		n, err := r.Read(buf)
		if n > 0 {
			watchdog.Reset(stallTimeout)
			if _, werr := store.part.WriteAt(buf[:n], off+total); werr != nil {
				return werr
			}
			total += int64(n)
			d.progress.addBytes(int64(n))
			store.addDone(idx, int64(n))
			if serr := store.maybeSave(false); serr != nil {
				return serr
			}
		}
		if err == io.EOF {
			seg := store.side.Segs[idx]
			if off+total >= seg.End+1 {
				return nil
			}
			return io.ErrUnexpectedEOF // truncated segment: retryable
		}
		if err != nil {
			if reqCtx.Err() != nil && ctx.Err() == nil {
				return errStall // idle watchdog fired
			}
			return err
		}
	}
}

// runAll downloads every manifest file with at most -j files in parallel.
func (d *downloader) runAll(ctx context.Context) error {
	files := append([]manifestFile(nil), d.manifest.Files...) // snapshot: patchSize mutates the manifest concurrently
	d.sem = make(chan struct{}, d.opts.concurrent)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for _, f := range files {
		wg.Add(1)
		go func(f manifestFile) {
			defer wg.Done()
			d.sem <- struct{}{}
			defer func() { <-d.sem }()
			if ctx.Err() != nil {
				return
			}
			if err := d.downloadFile(ctx, f); err != nil {
				if ctx.Err() == nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
			}
		}(f)
	}
	wg.Wait()
	return firstErr
}

// waitPause sleeps until the global 429/5xx pause expires.
func (d *downloader) waitPause(ctx context.Context) error {
	for {
		remaining := time.Until(time.Unix(0, d.pauseUntil.Load()))
		if remaining <= 0 {
			return nil
		}
		if err := sleepCtx(ctx, remaining); err != nil {
			return err
		}
	}
}

// extendPause pushes the global pause deadline out by the given seconds (max wins).
func (d *downloader) extendPause(seconds int) {
	until := time.Now().Add(time.Duration(seconds) * time.Second).UnixNano()
	for {
		old := d.pauseUntil.Load()
		if old >= until || d.pauseUntil.CompareAndSwap(old, until) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func backoffSeconds(attempt int) int {
	s := 1 << min(attempt, 6) // 1,2,4,...,64
	if s > 60 {
		s = 60
	}
	return s - rand.IntN(s/2+1) // 50%-100% of s; always >= 1
}

func retryAfterSeconds(h string) int {
	n, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || n <= 0 {
		return 0 // HTTP-date form ignored; caller falls back to backoff
	}
	return min(n, 120)
}
