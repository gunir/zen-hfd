package main

import (
	"errors"
	"os"
	"testing"
)

func TestParseRate(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		bad  bool
	}{
		{"500", 500, false},
		{"0", 0, false},
		{"800K", 800_000, false},
		{"6M", 6_000_000, false},
		{"6.5M", 6_500_000, false},
		{"1G", 1_000_000_000, false},
		{"", 0, true},
		{"K", 0, true},
		{"-5", 0, true},
		{"5M5", 0, true},
		{"6..5M", 0, true},
		{"abc", 0, true},
	}
	for _, c := range cases {
		got, err := parseRate(c.in)
		if c.bad {
			if err == nil {
				t.Errorf("parseRate(%q): expected error, got %d", c.in, got)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("parseRate(%q) = %d, %v; want %d", c.in, got, err, c.want)
		}
	}
}

func TestLimitRateBytesPrecedence(t *testing.T) {
	t.Setenv("ZENHF_LIMIT_RATE", "1M")
	t.Setenv("HFD_LIMIT_RATE", "2M")
	if got, _ := limitRateBytes(&options{limitRate: "6M"}); got != 6_000_000 {
		t.Errorf("CLI -l should win: got %d", got)
	}
	if got, _ := limitRateBytes(&options{}); got != 1_000_000 {
		t.Errorf("ZENHF_LIMIT_RATE should win over legacy: got %d", got)
	}
	os.Unsetenv("ZENHF_LIMIT_RATE")
	if got, _ := limitRateBytes(&options{}); got != 2_000_000 {
		t.Errorf("legacy HFD_LIMIT_RATE fallback failed: got %d", got)
	}
}

func TestKeepPathSemantics(t *testing.T) {
	inc := patternsToRegex([]string{"config.json"})
	exc := patternsToRegex([]string{"*.safetensors", "docs/*"})

	if !keepPath("config.json", inc, nil) {
		t.Error("config.json should match include")
	}
	// Unanchored substring semantics, matching hfd: nested paths containing the pattern match.
	if !keepPath("onnx/config.json", inc, nil) {
		t.Error("onnx/config.json should match include 'config.json' (substring semantics)")
	}
	if keepPath("readme.md", inc, nil) {
		t.Error("readme.md should not match include 'config.json'")
	}
	if keepPath("models/a.safetensors", nil, exc) {
		t.Error("*.safetensors should exclude")
	}
	if keepPath("docs/guide.md", nil, exc) {
		t.Error("docs/* should exclude")
	}
	if !keepPath("model.gguf", nil, nil) {
		t.Error("no filters should keep everything")
	}
}

func TestComputeSegments(t *testing.T) {
	small := computeSegments(665)
	if len(small) != 1 || small[0].Start != 0 || small[0].End != 664 {
		t.Fatalf("small file segments: %+v", small)
	}

	size := int64(548_118_077) // gpt2 pytorch_model.bin
	segs := computeSegments(size)
	if len(segs) != 17 {
		t.Fatalf("expected 17 segments, got %d", len(segs))
	}
	for i, s := range segs {
		if s.End < s.Start {
			t.Fatalf("segment %d inverted: %+v", i, s)
		}
		if i > 0 && s.Start != segs[i-1].End+1 {
			t.Fatalf("segment %d not contiguous: %+v after %+v", i, s, segs[i-1])
		}
		if s.End-s.Start+1 > segSize {
			t.Fatalf("segment %d larger than segSize", i)
		}
	}
	if segs[len(segs)-1].End != size-1 {
		t.Fatalf("last segment ends at %d, want %d", segs[len(segs)-1].End, size-1)
	}
}

func TestHuman(t *testing.T) {
	cases := []struct {
		in   int64
		want string
	}{
		{0, "0B"},
		{665, "665B"},
		{1500, "1.50KB"},
		{1_840_000, "1.84MB"},
		{5_630_000_000, "5.63GB"},
		{-5, "0B"},
	}
	for _, c := range cases {
		if got := human(c.in); got != c.want {
			t.Errorf("human(%d) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestNextPageLink(t *testing.T) {
	link := `<https://hf.co/api/x?page=2>; rel="next", <https://hf.co/api/x?page=5>; rel="last"`
	if got := nextPageLink(link); got != "https://hf.co/api/x?page=2" {
		t.Errorf("nextPageLink = %q", got)
	}
	if got := nextPageLink(""); got != "" {
		t.Errorf("empty link = %q", got)
	}
	if got := nextPageLink(`<https://hf.co/x>; rel="last"`); got != "" {
		t.Errorf("last-only link = %q", got)
	}
}

func TestVerifyContentRange(t *testing.T) {
	if err := verifyContentRange("bytes 0-99/1000", 0, 1000); err != nil {
		t.Errorf("valid range rejected: %v", err)
	}
	if err := verifyContentRange("bytes 100-199/1000", 100, 1000); err != nil {
		t.Errorf("valid range rejected: %v", err)
	}
	if err := verifyContentRange("", 0, 1000); err != nil {
		t.Errorf("missing header should pass: %v", err)
	}
	if err := verifyContentRange("garbage", 0, 1000); err != nil {
		t.Errorf("unparsable header should pass: %v", err)
	}
	if err := verifyContentRange("bytes 50-199/1000", 100, 1000); err == nil {
		t.Error("start mismatch should fail")
	}
	err := verifyContentRange("bytes 0-99/999", 0, 1000)
	if !errors.Is(err, errChanged) {
		t.Errorf("total mismatch should be errChanged, got %v", err)
	}
}

func TestRetryAfterSeconds(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"30", 30},
		{" 7 ", 7},
		{"999", 120}, // clamped
		{"0", 0},
		{"", 0},
		{"Wed, 21 Oct 2015 07:28:00 GMT", 0}, // date form ignored
	}
	for _, c := range cases {
		if got := retryAfterSeconds(c.in); got != c.want {
			t.Errorf("retryAfterSeconds(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestBackoffSecondsBounds(t *testing.T) {
	for a := 0; a < 20; a++ {
		s := backoffSeconds(a)
		if s < 1 || s > 60 {
			t.Fatalf("backoff(%d) = %d out of [1,60]", a, s)
		}
	}
}
