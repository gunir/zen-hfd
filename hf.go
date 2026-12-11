package main

// Hugging Face API client: metadata + gated check, tree size, recursive tree walk,
// and the on-disk manifest (cached file list with an options fingerprint).

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type manifestFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// manifest is persisted to <stateDir>/manifest.json. The fingerprint fields decide
// whether a cached file list can be reused; changing any option forces a re-walk.
type manifest struct {
	RepoID   string `json:"repo_id"`
	Revision string `json:"revision"`
	Endpoint string `json:"endpoint"`
	Dataset  bool   `json:"dataset"`
	Includes []string
	Excludes []string
	AuthSet  bool `json:"auth_set"`

	Files      []manifestFile `json:"files"`
	TotalFiles int            `json:"total_files"`
	TotalSize  int64          `json:"total_size"`
}

type treeEntry struct {
	Type string `json:"type"`
	Path string `json:"path"`
	Size int64  `json:"size"`
}

type client struct {
	opts     *options
	http     *http.Client
	stateDir string
	manifest *manifest
	mu       sync.Mutex // serializes manifest writes (patchSize runs in worker goroutines)
}

func newClient(o *options, stateDir string) *client {
	tr := &http.Transport{
		MaxIdleConns:        16,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 15 * time.Second,
	}
	return &client{
		opts:     o,
		http:     &http.Client{Transport: tr, Timeout: 120 * time.Second},
		stateDir: stateDir,
	}
}

// repoAPIPath is the models/... or datasets/... prefix used by the metadata APIs.
func (c *client) repoAPIPath() string {
	kind := "models"
	if c.opts.dataset {
		kind = "datasets"
	}
	return kind + "/" + escapeRepo(c.opts.repoID)
}

func escapeRepo(id string) string {
	parts := strings.Split(id, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}

func escapePath(p string) string {
	parts := strings.Split(p, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}

func (c *client) get(ctx context.Context, rawurl string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", rawurl, nil)
	if err != nil {
		return nil, err
	}
	if c.opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.opts.token)
	}
	return c.http.Do(req)
}

// ensureMetadata fetches (or reuses the cached) repo metadata and enforces the
// gated-repo credential check.
func (c *client) ensureMetadata(ctx context.Context) error {
	path := filepath.Join(c.stateDir, "repo_metadata.json")
	if data, err := os.ReadFile(path); err == nil {
		return c.checkGated(data)
	}
	apiPath := c.repoAPIPath()
	if c.opts.revision != "main" {
		apiPath += "/revision/" + escapePath(c.opts.revision)
	}
	resp, err := c.get(ctx, c.opts.endpoint+"/api/"+apiPath+"?blobs=true")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		snip := string(data)
		if len(snip) > 300 {
			snip = snip[:300]
		}
		return fmt.Errorf("failed to fetch metadata from %s/api/%s. HTTP status code: %d.\n%s",
			c.opts.endpoint, apiPath, resp.StatusCode, snip)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return c.checkGated(data)
}

// checkGated exits early for gated/private repos when credentials are missing,
// matching hfd's behavior (gated is false, true, or the string "manual").
func (c *client) checkGated(data []byte) error {
	var m struct {
		Gated json.RawMessage `json:"gated"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return nil // unparsable metadata: skip the gated check rather than block
	}
	g := strings.TrimSpace(string(m.Gated))
	if g != "" && g != "false" && g != "null" && (c.opts.token == "" || c.opts.username == "") {
		return fmt.Errorf("the repository requires authentication, but --hf_username and --hf_token are not passed. " +
			"Please get a token from https://huggingface.co/settings/tokens.")
	}
	return nil
}

// fetchTreeSize returns the total size of the revision (cheap, branch-specific).
// ok is false when the endpoint lacks this API; callers treat size as unknown.
func (c *client) fetchTreeSize(ctx context.Context) (size int64, ok bool) {
	apiPath := c.repoAPIPath() + "/treesize/" + escapePath(c.opts.revision)
	resp, err := c.get(ctx, c.opts.endpoint+"/api/"+apiPath)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return 0, false
	}
	var m struct {
		Size int64 `json:"size"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&m); err != nil {
		return 0, false
	}
	return m.Size, true
}

// loadOrWalk returns the cached manifest when its fingerprint matches the current
// options, otherwise walks the repo tree and persists a fresh one.
func (c *client) loadOrWalk(ctx context.Context) (*manifest, error) {
	path := filepath.Join(c.stateDir, "manifest.json")
	if data, err := os.ReadFile(path); err == nil {
		var m manifest
		if json.Unmarshal(data, &m) == nil && m.matches(c.opts) {
			c.manifest = &m
			return &m, nil
		}
	}
	inc := patternsToRegex(c.opts.includes)
	exc := patternsToRegex(c.opts.excludes)
	fmt.Printf("%sListing files...%s", colorDim, colorNC)
	files, err := c.walkTree(ctx, inc, exc)
	fmt.Print("\r\033[K")
	if err != nil {
		return nil, fmt.Errorf("failed to list repository files: %w (re-run to retry)", err)
	}
	m := &manifest{
		RepoID:   c.opts.repoID,
		Revision: c.opts.revision,
		Endpoint: c.opts.endpoint,
		Dataset:  c.opts.dataset,
		Includes: c.opts.includes,
		Excludes: c.opts.excludes,
		AuthSet:  c.opts.token != "",
		Files:    files,
	}
	sum := int64(0)
	for _, f := range files {
		sum += f.Size
	}
	fmt.Printf("%sListed %d files (%s)%s\n", colorDim, len(files), human(sum), colorNC)
	if err := c.saveManifest(m); err != nil {
		return nil, err
	}
	c.manifest = m
	return m, nil
}

func (m *manifest) matches(o *options) bool {
	return m.RepoID == o.repoID && m.Revision == o.revision && m.Endpoint == o.endpoint &&
		m.Dataset == o.dataset && m.AuthSet == (o.token != "") &&
		eqStrings(m.Includes, o.includes) && eqStrings(m.Excludes, o.excludes)
}

func eqStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *client) saveManifest(m *manifest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(c.stateDir, "manifest.json.tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(c.stateDir, "manifest.json"))
}

// patchSize updates a manifest entry when the remote size differs from the listed one
// (force-push between listing and download), so the size-diff loop converges.
func (c *client) patchSize(path string, size int64) {
	if c.manifest == nil {
		return
	}
	for i := range c.manifest.Files {
		if c.manifest.Files[i].Path == path {
			c.manifest.Files[i].Size = size
			_ = c.saveManifest(c.manifest)
			return
		}
	}
}

// walkTree pages through the recursive tree API, keeping only files that match the
// include/exclude filters.
func (c *client) walkTree(ctx context.Context, inc, exc *regexp.Regexp) ([]manifestFile, error) {
	apiPath := c.repoAPIPath()
	u := fmt.Sprintf("%s/api/%s/tree/%s?recursive=true&expand=false",
		c.opts.endpoint, apiPath, escapePath(c.opts.revision))
	var files []manifestFile
	for u != "" {
		resp, err := c.get(ctx, u)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode != 200 {
			snip := string(data)
			if len(snip) > 300 {
				snip = snip[:300]
			}
			return nil, fmt.Errorf("tree API returned HTTP %d: %s", resp.StatusCode, snip)
		}
		var entries []treeEntry
		if err := json.Unmarshal(data, &entries); err != nil {
			return nil, fmt.Errorf("parsing tree page: %w", err)
		}
		for _, e := range entries {
			if e.Type != "file" || !keepPath(e.Path, inc, exc) {
				continue
			}
			files = append(files, manifestFile{Path: e.Path, Size: e.Size})
		}
		u = nextPageLink(resp.Header.Get("Link"))
	}
	return files, nil
}

func keepPath(path string, inc, exc *regexp.Regexp) bool {
	if inc != nil && !inc.MatchString(path) {
		return false
	}
	if exc != nil && exc.MatchString(path) {
		return false
	}
	return true
}

// nextPageLink extracts the rel="next" URL from a pagination Link header.
func nextPageLink(link string) string {
	for _, part := range strings.Split(link, ",") {
		if !strings.Contains(part, `rel="next"`) {
			continue
		}
		start := strings.Index(part, "<")
		end := strings.Index(part, ">")
		if start >= 0 && end > start {
			return part[start+1 : end]
		}
	}
	return ""
}

// patternsToRegex turns wildcard patterns ('*' matches any run of characters, everything
// else literal) into one unanchored alternation regex, matching hfd's semantics.
func patternsToRegex(pats []string) *regexp.Regexp {
	if len(pats) == 0 {
		return nil
	}
	parts := make([]string, len(pats))
	for i, p := range pats {
		q := regexp.QuoteMeta(p)
		q = strings.ReplaceAll(q, `\*`, `.*`)
		parts[i] = q
	}
	return regexp.MustCompile(strings.Join(parts, "|"))
}

// human formats a byte count with decimal units, matching the HF UI and hfd.
func human(b int64) string {
	if b < 0 {
		b = 0
	}
	units := []string{"B", "KB", "MB", "GB", "TB", "PB"}
	v := float64(b)
	i := 0
	for v >= 1000 && i < len(units)-1 {
		v /= 1000
		i++
	}
	if i == 0 {
		return strconv.FormatInt(int64(v), 10) + "B"
	}
	return strconv.FormatFloat(v, 'f', 2, 64) + units[i]
}
