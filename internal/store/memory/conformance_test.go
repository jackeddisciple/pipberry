package memory_test

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/storetest"
)

func TestConformanceStrong(t *testing.T) {
	storetest.Suite{New: storetest.MemoryFactory(memory.S3Strong, 1)}.Run(t)
}
