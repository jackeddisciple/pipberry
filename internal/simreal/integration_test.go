//go:build integration

package simreal

import (
	"cmp"
	"os"
	"testing"
)

// Only `make sim-real` judges the numbers: a busy CI runner proves nothing
// about time.
func TestIntegrationBothSidesOnMinIO(t *testing.T) {
	b, err := NewBucket(t.Context(), cmp.Or(os.Getenv("PIPBERRY_S3_ENDPOINT"), "http://127.0.0.1:19000"), "pipberry-lab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Clean(); err != nil {
			t.Error(err)
		}
	})
	for _, id := range []string{"SC-01", "SC-09"} {
		row, err := Compare(t.Context(), scenario(t, id), calibration(t), 1, 2, b.Open)
		if err != nil {
			t.Fatal(err)
		}
		if row.Real.Acked == 0 || row.Real.Commits == 0 {
			t.Errorf("%s: %+v", id, row.Real)
		}
		t.Logf("%s: median wait %v simulated, %v real", id, row.Sim.Quantile(500), row.Real.Quantile(500))
	}
}

func TestIntegrationABillableEndpointIsRefused(t *testing.T) {
	if _, err := NewBucket(t.Context(), "https://account.r2.cloudflarestorage.com", "x"); err == nil {
		t.Fatal("not refused")
	}
}
