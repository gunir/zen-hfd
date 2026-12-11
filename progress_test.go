package main

import "testing"

func TestRateSinceExcludesResumedCredits(t *testing.T) {
	cases := []struct {
		name                           string
		now, resumed, prevNow, prevRes int64
		dt                             int64
		want                           int64
	}{
		// The resume bug scenario: doneBytes jumps 100 purely from credited resumed
		// bytes — speed must stay 0.
		{"credit-only jump", 100, 100, 0, 0, 1, 0},
		// Ordinary streaming counts fully.
		{"streaming", 50, 0, 0, 0, 1, 50},
		// Credit arriving mid-interval must not inflate speed.
		{"credit mid-interval", 200, 150, 100, 100, 1, 50},
		// Streaming plus credit in the same interval.
		{"stream plus credit", 300, 200, 100, 100, 2, 50}, // eff=50 over 2s
		// Nonsensical counters must not yield negative speed.
		{"negative guard", 50, 100, 100, 0, 1, 0},
		// Zero dt is normalized to 1s.
		{"zero dt", 100, 0, 0, 0, 0, 100},
	}
	for _, c := range cases {
		if got := rateSince(c.now, c.resumed, c.prevNow, c.prevRes, c.dt); got != c.want {
			t.Errorf("%s: rateSince(%d,%d,%d,%d,%d) = %d, want %d",
				c.name, c.now, c.resumed, c.prevNow, c.prevRes, c.dt, got, c.want)
		}
	}
}
