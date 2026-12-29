package pipberry

import (
	"context"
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
	case errors.Is(err, ErrOffsetOutOfRange):
		return conformance.ErrOffsetOutOfRange
	case errors.Is(err, ErrOverLimit):
		return conformance.ErrOverLimit
	}
	return "unmapped: " + err.Error()
}

func readOptions(r *conformance.Read) []ConsumerOption {
	opts := []ConsumerOption{StopAtEnd()}
	if r.From != nil {
		opts = append(opts, FromOffset(*r.From))
	}
	switch r.OnTrimmed {
	case "skip":
		opts = append(opts, OnTrimmed(SkipTrimmed))
	case "fail":
		opts = append(opts, OnTrimmed(FailTrimmed))
	}
	return opts
}

func readStep(ctx context.Context, c *Consumer, records int) conformance.ReadOutcome {
	var out conformance.ReadOutcome
	for (records == 0 || len(out.Offsets) < records) && c.Next(ctx) {
		out.Offsets = append(out.Offsets, c.Record().Offset)
	}
	out.Skipped = c.Skipped()
	if err := c.Err(); err != nil {
		out.Error = category(err)
	}
	return out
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
			var reads []conformance.ReadOutcome
			consumers := map[string]*Consumer{}
			for _, step := range v.Steps {
				if step.Trim != nil {
					cl.Trim(*step.Trim)
					continue
				}
				if r := step.Read; r != nil {
					if consumers[r.Consumer] == nil {
						consumers[r.Consumer] = c.Consumer(v.Topic.Name, r.Partition, readOptions(r)...)
					}
					reads = append(reads, readStep(ctx, consumers[r.Consumer], r.Records))
					continue
				}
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
			if diffs := cl.Check(outcomes, reads...); len(diffs) > 0 {
				t.Errorf("%s\n  %s", v.Description, strings.Join(diffs, "\n  "))
			}
		})
	}
}
