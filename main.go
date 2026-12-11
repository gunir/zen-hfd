// Command zen-hf downloads models and datasets from Hugging Face with excellent resume
// and bandwidth limiting. Single static binary, standard library only.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const version = "1.0.0"

const (
	colorRed    = "\033[0;31m"
	colorGreen  = "\033[0;32m"
	colorYellow = "\033[1;33m"
	colorDim    = "\033[2m"
	colorBold   = "\033[1m"
	colorNC     = "\033[0m"
)

const stateDirName = ".zen-hf"

// errHelpUnknownOption is returned for unrecognized flags; run() renders the help.
var errHelpUnknownOption = fmt.Errorf("help")

type options struct {
	repoID     string
	includes   []string
	excludes   []string
	username   string
	token      string
	threads    int // -x: segments per file
	concurrent int // -j: files in parallel
	limitRate  string
	dataset    bool
	localDir   string
	revision   string
	endpoint   string
}

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		displayHelp()
		return 1
	}
	switch args[0] {
	case "-h", "--help":
		displayHelp()
		return 1
	case "-V", "--version":
		fmt.Printf("zen-hf %s\n", version)
		return 0
	case "install":
		return installSelf()
	case "uninstall":
		return uninstallSelf()
	}

	opts, err := parseArgs(args)
	if err != nil {
		if err == errHelpUnknownOption {
			displayHelp()
			return 1
		}
		fmt.Printf("%s[Error] %s%s\n", colorRed, err, colorNC)
		return 1
	}
	return download(opts)
}

func parseArgs(args []string) (*options, error) {
	o := &options{threads: 4, concurrent: 5, revision: "main"}
	o.endpoint = strings.TrimRight(os.Getenv("HF_ENDPOINT"), "/")
	if o.endpoint == "" {
		o.endpoint = "https://huggingface.co"
	}
	o.repoID = args[0]

	i := 1
	value := func(flag string) (string, error) {
		if i+1 >= len(args) {
			return "", fmt.Errorf("missing value for %s", flag)
		}
		i++
		return args[i], nil
	}
	for i < len(args) {
		a := args[i]
		switch a {
		case "--include", "--exclude":
			target := &o.includes
			if a == "--exclude" {
				target = &o.excludes
			}
			i++
			for i < len(args) && !strings.HasPrefix(args[i], "-") {
				*target = append(*target, args[i])
				i++
			}
		case "--hf_username":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			o.username = v
			i++
		case "--hf_token":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			o.token = v
			i++
		case "-x", "-j":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			name := "threads (-x)"
			if a == "-j" {
				name = "concurrent downloads (-j)"
			}
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 10 {
				return nil, fmt.Errorf("%s must be 1-10", name)
			}
			if a == "-x" {
				o.threads = n
			} else {
				o.concurrent = n
			}
			i++
		case "-l", "--limit-rate":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			if _, err := parseRate(v); err != nil {
				return nil, err
			}
			o.limitRate = v
			i++
		case "--dataset":
			o.dataset = true
			i++
		case "--local-dir":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			o.localDir = v
			i++
		case "--revision":
			v, err := value(a)
			if err != nil {
				return nil, err
			}
			o.revision = v
			i++
		default:
			return nil, errHelpUnknownOption
		}
	}
	return o, nil
}

// limitRateBytes resolves the bandwidth cap: CLI -l wins, then ZENHF_LIMIT_RATE,
// then the legacy HFD_LIMIT_RATE alias. 0 means unlimited.
func limitRateBytes(o *options) (int64, error) {
	raw := o.limitRate
	if raw == "" {
		raw = os.Getenv("ZENHF_LIMIT_RATE")
	}
	if raw == "" {
		raw = os.Getenv("HFD_LIMIT_RATE")
	}
	if raw == "" {
		return 0, nil
	}
	return parseRate(raw)
}

// parseRate converts a rate such as 6M, 6.5M, 800K, 1G or plain bytes/sec into
// integer bytes/sec (decimal units, matching the speed shown in the progress line).
func parseRate(s string) (int64, error) {
	mult := 1.0
	num := s
	if s != "" {
		switch u := strings.ToUpper(s[len(s)-1:]); u {
		case "K":
			mult, num = 1000, s[:len(s)-1]
		case "M":
			mult, num = 1e6, s[:len(s)-1]
		case "G":
			mult, num = 1e9, s[:len(s)-1]
		}
	}
	f, err := strconv.ParseFloat(num, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("invalid rate %q; use bytes/sec or a K/M/G suffix, e.g. 6M, 6.5M, 800K", s)
	}
	return int64(f * mult), nil
}

func download(o *options) int {
	limitBytes, err := limitRateBytes(o)
	if err != nil {
		fmt.Printf("%s[Error] %s%s\n", colorRed, err, colorNC)
		return 1
	}

	localDir := o.localDir
	if localDir == "" {
		localDir = o.repoID
		if i := strings.Index(localDir, "/"); i >= 0 {
			localDir = localDir[i+1:]
		}
	}
	stateDir := filepath.Join(localDir, stateDirName)
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		fmt.Printf("%s[Error] creating %s: %v%s\n", colorRed, localDir, err, colorNC)
		return 1
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		fmt.Printf("%s[Error] creating %s: %v%s\n", colorRed, stateDir, err, colorNC)
		return 1
	}
	os.Chmod(stateDir, 0o700) // best effort; the dir holds cached URLs that may carry the token

	ctx := signalContext()
	client := newClient(o, stateDir)

	fmt.Printf("%s%s%s (%s)\n", colorBold, o.repoID, colorNC, o.revision)
	if err := client.ensureMetadata(ctx); err != nil {
		fmt.Printf("%s[Error] %v%s\n", colorRed, err, colorNC)
		return 1
	}

	treeSize, haveTreeSize := client.fetchTreeSize(ctx)
	if haveTreeSize {
		fmt.Printf("%sRepository size: %s%s\n", colorDim, human(treeSize), colorNC)
	}

	m, err := client.loadOrWalk(ctx)
	if err != nil {
		fmt.Printf("%s[Error] %v%s\n", colorRed, err, colorNC)
		return 1
	}

	// Whole-revision total from treesize; the summed filtered size when include/exclude narrows it.
	sum := int64(0)
	for _, f := range m.Files {
		sum += f.Size
	}
	if !haveTreeSize || len(m.Includes) > 0 || len(m.Excludes) > 0 {
		m.TotalSize = sum
	} else {
		m.TotalSize = treeSize
	}
	m.TotalFiles = len(m.Files)
	if m.TotalFiles == 0 {
		fmt.Printf("%sRepository has no matching files.%s\n", colorGreen, colorNC)
		return 0
	}

	d := newDownloader(o, client, localDir, limitBytes, m)

	// Credit files that are already complete, then report what is still needed.
	needed := 0
	for _, f := range m.Files {
		if st, err := os.Stat(d.finalPath(f.Path)); err == nil && st.Size() == f.Size {
			d.progress.creditFile(f.Size) // complete before this run: counts as progress, not speed
			continue
		}
		needed++
	}
	if needed == 0 {
		fmt.Printf("%sUp to date. %d %s in %s%s\n", colorGreen, m.TotalFiles, fileNoun(m.TotalFiles), localDir, colorNC)
		return 0
	}

	verb := "Downloading"
	if hasLocalData(localDir) {
		verb = "Resuming"
	}
	fmt.Printf("%s %d/%d %s to %s · Ctrl+C to stop, re-run to resume\n", verb, needed, m.TotalFiles, fileNoun(m.TotalFiles), localDir)
	if limitBytes > 0 {
		fmt.Printf("%sBandwidth limit: %s/s%s\n", colorDim, human(limitBytes), colorNC)
	}

	d.progress.start()
	err = d.runAll(ctx)
	d.progress.stopMonitor()

	// Cancellation (Ctrl+C) wins over any worker error: the run is resumable, not failed.
	if ctx.Err() != nil {
		fmt.Printf("\n%sInterrupted. Re-run to resume.%s\n", colorYellow, colorNC)
		return 130
	}
	if err != nil {
		fmt.Printf("%sDownload incomplete. Re-run to resume. %v%s\n", colorRed, err, colorNC)
		return 1
	}
	fmt.Printf("%sDone. %d %s, %s in %s%s\n", colorGreen, m.TotalFiles, fileNoun(m.TotalFiles), human(m.TotalSize), localDir, colorNC)
	return 0
}

// signalContext cancels ctx on the first SIGINT/SIGTERM and force-exits on a second one.
func signalContext() context.Context {
	sig := make(chan os.Signal, 2)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-sig
		cancel()
		fmt.Printf("\n%sStopping download, please wait... (press Ctrl+C again to force stop)%s\n", colorYellow, colorNC)
		<-sig
		os.Exit(1)
	}()
	return ctx
}

func fileNoun(n int) string {
	if n == 1 {
		return "file"
	}
	return "files"
}

// hasLocalData reports whether anything besides the state dir exists in localDir.
func hasLocalData(dir string) bool {
	found := false
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == stateDirName && p != dir {
				return filepath.SkipDir
			}
			return nil
		}
		found = true
		return filepath.SkipAll
	})
	return found
}

func installSelf() int {
	exe, err := os.Executable()
	if err != nil {
		fmt.Printf("%s[Error] %v%s\n", colorRed, err, colorNC)
		return 1
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	bindir := "/usr/local/bin"
	if !dirWritable(bindir) {
		home, err := os.UserHomeDir()
		if err != nil {
			fmt.Printf("%s[Error] %v%s\n", colorRed, err, colorNC)
			return 1
		}
		bindir = filepath.Join(home, ".local", "bin")
	}
	target := filepath.Join(bindir, "zen-hf")
	if err := copyFile(exe, target, 0o755); err != nil {
		fmt.Printf("%s[Error] installing to %s: %v%s\n", colorRed, target, err, colorNC)
		return 1
	}
	fmt.Printf("Installed zen-hf %s to %s\n", version, target)
	if !onPath(bindir) {
		fmt.Printf("Add to PATH: export PATH=\"%s:$PATH\"\n", bindir)
	}
	return 0
}

func uninstallSelf() int {
	candidates := []string{"/usr/local/bin/zen-hf"}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".local", "bin", "zen-hf"))
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			if err := os.Remove(c); err != nil {
				fmt.Printf("%s[Error] removing %s: %v (on Windows, delete it manually)%s\n", colorRed, c, err, colorNC)
				return 1
			}
			fmt.Printf("Uninstalled %s\n", c)
			return 0
		}
	}
	fmt.Printf("zen-hf is not installed (looked in: %s)\n", strings.Join(candidates, ", "))
	return 1
}

func dirWritable(dir string) bool {
	t := filepath.Join(dir, fmt.Sprintf(".zen-hf-wtest-%d", os.Getpid()))
	f, err := os.OpenFile(t, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return false
	}
	f.Close()
	os.Remove(t)
	return true
}

func onPath(dir string) bool {
	for _, p := range strings.Split(os.Getenv("PATH"), string(os.PathListSeparator)) {
		if p == dir {
			return true
		}
	}
	return false
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, dst)
}

func displayHelp() {
	fmt.Printf(`Usage:
  zen-hf <REPO_ID> [--include include_pattern1 include_pattern2 ...] [--exclude exclude_pattern1 exclude_pattern2 ...] [--hf_username username] [--hf_token token] [-x threads] [-j jobs] [-l rate] [--dataset] [--local-dir path] [--revision rev]

Description:
  Downloads a model or dataset from Hugging Face with resumable segmented
  downloads and an overall bandwidth cap. Single binary, no dependencies.

Arguments:
  REPO_ID         The Hugging Face repo ID (Required)
                  Format: 'org_name/repo_name' or legacy format (e.g., gpt2)
Options:
  include/exclude_pattern The patterns to match against file path.
                  '*' matches any characters; e.g., '--exclude *.safetensors',
                  '--include vae/*'.
  --include       (Optional) Patterns to include files for downloading (multiple allowed).
  --exclude       (Optional) Patterns to exclude files from downloading (multiple allowed).
  --hf_username   (Optional) Hugging Face username for authentication (not email).
  --hf_token      (Optional) Hugging Face token for authentication.
  -x              (Optional) Number of download segments per file (default: 4).
  -j              (Optional) Number of concurrent file downloads (default: 5).
  -l, --limit-rate (Optional) Cap TOTAL download speed across all files/segments.
                  Accepts bytes/sec or a K/M/G suffix (decimal, 1M = 1,000,000 B/s),
                  decimals allowed, e.g. '6M', '6.5M', '800K'. Default: unlimited.
                  Can also be set via ZENHF_LIMIT_RATE (or legacy HFD_LIMIT_RATE).
  --dataset       (Optional) Flag to indicate downloading a dataset.
  --local-dir     (Optional) Directory path to store the downloaded data.
                  Defaults to the current directory with a subdirectory named 'repo_name'
                  if REPO_ID is composed of 'org_name/repo_name'.
  --revision      (Optional) Model/Dataset revision to download (default: main).

Environment:
  HF_ENDPOINT       (Optional) Override the Hugging Face endpoint (default: https://huggingface.co).

Commands:
  install         Install zen-hf as a system binary (to /usr/local/bin, or ~/.local/bin if not writable).
  uninstall       Remove the installed binary.
  -V, --version   Print version.

Example:
  zen-hf gpt2
  zen-hf bigscience/bloom-560m --exclude *.safetensors
  zen-hf meta-llama/Llama-2-7b --hf_username myuser --hf_token mytoken -x 4
  zen-hf lavita/medical-qa-shared-task-v1-toy --dataset
  zen-hf bartowski/Phi-3.5-mini-instruct-exl2 --revision 5_0
  zen-hf Qwen/Qwen2.5-7B-Instruct -l 6M
`)
}
