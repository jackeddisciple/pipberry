package pipberry

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/sdk/conformance"
)

func category(err error) string {
	switch {
	case errors.Is(err, ErrUnknownResult):
		return conformance.ErrUnknownResult
	case errors.Is(err, ErrOutOfOrderSequence):
		return conformance.ErrOutOfOrderSequence
	case errors.Is(err, ErrUnknownProducer):
		return conformance.ErrUnknownProducer
	case errors.Is(err, ErrInvalid):
		return conformance.ErrInvalid
	case errors.Is(err, ErrTopicNotFound):
		return conformance.ErrTopicNotFound
	case errors.Is(err, ErrClosed):
		return conformance.ErrClosed
	case errors.Is(err, ErrNotSent):
		return conformance.ErrNotSent
	}
	return "unmapped: " + err.Error()
}

func TestConformanceVectors(t *testing.T) {
	vectors, err := conformance.Load("../conformance/vectors")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			t.Parallel()
			cl := conformance.Start(v)
			defer cl.Close()
			urls := cl.URLs()
			c := dial(t, urls[0], WithEndpoints(urls[1:]...))
			opts := ProducerOptions{MaxBatchDelay: time.Hour, RetryTimeout: 30 * time.Second}
			if v.Producer.RetryTimeoutMs > 0 {
				opts.RetryTimeout = time.Duration(v.Producer.RetryTimeoutMs) * time.Millisecond
			}
			p := c.Producer(v.Topic.Name, opts)
			ctx := testCtx(t)
			var outcomes []conformance.Outcome
			for _, step := range v.Steps {
				var rs []*Result
				for _, r := range step.Send.Records {
					rec := Record{Value: r.Bytes()}
					if r.Key != nil {
						rec.Key = []byte(*r.Key)
					}
					for k, hv := range r.Headers {
						rec.Headers = append(rec.Headers, Header{Key: k, Value: []byte(hv)})
					}
					rs = append(rs, p.SendTo(ctx, step.Send.Partition, rec))
				}
				_ = p.Flush(ctx)
				for _, r := range rs {
					off, err := r.Wait(ctx)
					if err != nil {
						outcomes = append(outcomes, conformance.Outcome{Error: category(err)})
					} else {
						outcomes = append(outcomes, conformance.Outcome{Offset: &off})
					}
				}
			}
			if diffs := cl.Check(outcomes); len(diffs) > 0 {
				t.Errorf("%s\n  %s", v.Description, strings.Join(diffs, "\n  "))
			}
		})
	}
}
