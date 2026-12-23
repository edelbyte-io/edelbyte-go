package retry

import (
	"math"
	"testing"
	"time"
)

func TestDelay(t *testing.T) {
	const s = time.Second
	for _, tc := range []struct {
		name   string
		policy Policy
		want   []time.Duration
	}{
		{"zero value is the default", Policy{}, []time.Duration{s, 2 * s, 4 * s}},
		{"no retry", NoRetry(), nil},
		{"capped", ExponentialBackoff(8, s, 30*s), []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 30 * s, 30 * s}},
		{"no overflow", ExponentialBackoff(4, math.MaxInt64/2, math.MaxInt64), []time.Duration{math.MaxInt64 / 2,
			math.MaxInt64 - 1, math.MaxInt64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, want := range tc.want {
				if got, ok := tc.policy.Delay(i + 1); !ok || got != want {
					t.Errorf("Delay(%d) = %v, %v, want %v", i+1, got, ok, want)
				}
			}
			if _, ok := tc.policy.Delay(len(tc.want) + 1); ok {
				t.Errorf("Delay(%d) allows a retry, want none", len(tc.want)+1)
			}
		})
	}
}

func TestErr(t *testing.T) {
	for name, p := range map[string]Policy{
		"attempts":    ExponentialBackoff(0, 0, 0),
		"first delay": ExponentialBackoff(4, 0, time.Second),
		"max delay":   ExponentialBackoff(4, time.Second, time.Millisecond),
	} {
		if p.Err() == nil {
			t.Errorf("%s: Err() = nil, want a refusal", name)
		}
	}
	if err := ExponentialBackoff(1, time.Second, time.Second).Err(); err != nil {
		t.Errorf("Err() = %v, want nil", err)
	}
}
