package providerlab

import (
	"context"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Client is one client of a provider, with connections of its own.
type Client interface {
	store.Store
	CreateUpload(ctx context.Context, key string) (string, store.Result)
	UploadPart(ctx context.Context, key, upload string, n int, body []byte) store.Result
	CompleteUpload(ctx context.Context, key, upload string, etags []string) store.Result
	AbortUpload(ctx context.Context, key, upload string) store.Result
}

type ClientConfig struct {
	// Prefix is the namespace of a suite. Clients with the same prefix see
	// the same keys.
	Prefix string
	// Faulty clients go through Target.Faults.
	Faulty bool
	// Timeout bounds each request, DefaultTimeout if zero.
	Timeout time.Duration
}

const DefaultTimeout = 10 * time.Second

// Target is a provider under test.
type Target struct {
	// Provider names its capability profile.
	Provider string
	Endpoint string
	// Variant tells runs of one provider apart, such as "versioned".
	Variant string
	// Local targets cost nothing, simulated ones are not even real.
	Local, Simulated bool

	Open func(ctx context.Context, c ClientConfig) (Client, error)
	// Meter counts every request of every client.
	Meter *store.Meter
	// Faults changes what happens to faulty clients. Nil if no fault proxy
	// runs, and suites that need one are skipped.
	Faults interface {
		Set(ctx context.Context, f faultproxy.Fault) error
	}
	// Degrade takes the store below its quorum and back. Nil if it cannot.
	Degrade func(ctx context.Context, on bool) error
	// Verifier is the program that audits what PL-15 leaves, which is
	// skipped without one. Audit runs it on a prefix. What it sends is
	// metered too.
	Verifier string
	Audit    func(ctx context.Context, program, prefix string) (*audit.Report, error)
	// Clean removes what a prefix holds and returns how much is left. The
	// requests it takes are metered too.
	Clean func(ctx context.Context, prefix string) (left int, err error)
}
