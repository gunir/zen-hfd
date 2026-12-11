# zen-hf

Hugging Face CLI downloader in Go: excellent resume, bandwidth limiting, one static binary.
Standard library only — no dependencies, no cgo. Replaces the deprecated bash hfd
(same CLI surface).

## Build

```
go build -trimpath -ldflags="-s -w" -o zen-hf .
```

Cross-compile (no toolchain files needed, pure Go):

```
GOOS=linux   GOARCH=arm64  go build -trimpath -ldflags="-s -w" -o dist/zen-hf-linux-arm64  .
GOOS=darwin  GOARCH=arm64  go build -trimpath -ldflags="-s -w" -o dist/zen-hf-darwin-arm64 .
GOOS=windows GOARCH=amd64  go build -trimpath -ldflags="-s -w" -o dist/zen-hf-windows.exe  .
```

Result: ~6-7 MB static binaries for linux/darwin/windows on amd64/arm64.

## Usage

```
zen-hf <REPO_ID> [--include pat1 pat2 ...] [--exclude pat1 ...] [--hf_username u] [--hf_token t]
          [-x segments] [-j parallel-files] [-l 6M] [--dataset] [--local-dir path] [--revision rev]
zen-hf install | uninstall | --version
```

`-l` caps the TOTAL speed across all files and segments (K/M/G suffixes, decimals).
Env: `HF_ENDPOINT`, `ZENHF_LIMIT_RATE` (legacy `HFD_LIMIT_RATE` also read).

## How it works

- **Listing**: HF tree API (paginated, resumable), include/exclude wildcard filters,
  cached in `.zen-hf/manifest.json` with an options fingerprint; `treesize` gives the total.
- **Identity**: each file is resolved with a 1-byte ranged GET; `(X-Repo-Commit,
  X-Linked-Etag/ETag, size)` identifies the content. Signed CDN URLs are re-resolved
  when they expire (403/400/410/416); repo credentials are never sent to CDN hosts.
- **Resume**: sparse `.part` file + `.part.json` sidecar tracking per-segment progress.
  Data is synced before the sidecar is written, so a crash can never claim unwritten bytes.
  Completed files are size-checked and skipped; wrong-size copies are refetched.
- **Speed**: `-x` segment workers per file over a 32 MB-segment work queue, `-j` files in
  parallel, HTTP/1.1 only (HTTP/2 would defeat segmenting), one shared token-bucket limiter.
- **Robustness**: exponential backoff with jitter, `Retry-After` honored via a global pause,
  30 s idle-stall watchdog, 200-instead-of-206 fallback, Content-Range verification.
- **Progress**: one in-place line (files, bytes, speed, ETA) from atomic counters, no disk scans.

## State directory

`.zen-hf/` (mode 700) inside the download dir holds `manifest.json` and `repo_metadata.json`.
Files completed by the old bash hfd are reused (size check); in-progress aria2 `.aria2`
downloads are not — they restart once under zen-hf.

## Live test — hexgrad/Kokoro-82M (72 files, 363.32 MB), 2026-12-11

- **Bandwidth cap**: `-l 5M` measured 5001 / 5002 KB/s in consecutive 5-second windows
  (within 0.04% of the cap); a `-l 20M` run held 20.00–20.05 MB/s on every progress tick.
- **Abort + resume**: SIGINT at 33.2 MB (exit 130, `.part` + sidecar kept) → re-run
  resumed from the sidecar, progress continued 10% → 95%, finished exit 0.
- **Integrity**: sha256 of the aborted-and-resumed `kokoro-v1_0.pth` equals HF's
  `X-Linked-Etag` (`496dba11…`) exactly; all 72 file sizes match the API listing;
  re-run reports `Up to date`.
- **Speed display** excludes resumed credits, so a resume shows no fake throughput spike.

## Tests

```
go test -race ./...
```

Covers the rate limiter (accuracy, concurrency, cancellation), rate/pattern parsing,
segment computation, resume-credit speed accounting, progress formatting, pagination,
and range verification.
