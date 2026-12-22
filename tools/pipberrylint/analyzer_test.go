package pipberrylint

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

// The planted package must be rejected line by line, so the linter cannot
// silently rot; the other packages must produce nothing.
func TestPlantedNondeterminismIsRejected(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		module+"internal/core/planted",
		module+"internal/core/clean",
		module+"internal/check/refmodel",
		module+"internal/runtime",
		module+"internal/corelike",
	)
}

func TestScope(t *testing.T) {
	for path, want := range map[string]bool{
		module + "internal/core":              true,
		module + "internal/core/writer":       true,
		module + "internal/core/writer_test":  true,
		module + "internal/liveness":          true,
		module + "internal/check/refmodel":    true,
		module + "internal/check/history":     true,
		module + "internal/sim":               true,
		module + "internal/simulation":        false,
		module + "internal/corelike":          false,
		module + "internal/check":             false,
		module + "internal/check/linear":      false,
		module + "internal/runtime":           false,
		module + "internal/store/memory":      false,
		"example.com/internal/core/somewhere": false,
	} {
		if got := inScope(path); got != want {
			t.Errorf("inScope(%q) = %v", path, got)
		}
	}
}
