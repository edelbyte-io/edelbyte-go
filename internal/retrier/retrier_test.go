package retrier

import (
	"testing"

	"go.edelbyte.io/sdk/api/retry"
)

// Clients refused together must not come back together, nor at once.
func TestJitter(t *testing.T) {
	r := New(retry.NoRetry())
	seen := map[float64]bool{}
	for range 100 {
		share := r.Jitter()
		if share < jitterLow || share > 1 {
			t.Fatalf("share = %v, want %v to 1", share, jitterLow)
		}
		seen[share] = true
	}
	if len(seen) < 2 {
		t.Error("every wait gets the same share")
	}
}
