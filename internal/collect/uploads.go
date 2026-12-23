// Package collect runs the garbage collector against a real store.
package collect

import (
	"context"
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// UploadAge is how old an unfinished multipart upload must be to count as
// abandoned, the same day a bucket lifecycle rule would give it.
const UploadAge = 24 * time.Hour

type UploadReport struct {
	Abandoned uint64 `json:"abandoned"`
	Aborted   uint64 `json:"aborted"`
	Failed    uint64 `json:"failed"`
	// Young ones may still be under way.
	Young uint64 `json:"young"`
	// Reason is set if the uploads could not all be listed.
	Reason string `json:"reason,omitempty"`
}

// AbortUploads drops the abandoned multipart uploads of the log's keys.
// Pipberry never uploads in parts, but tools that copy a bucket do. tell,
// if set, hears of each one and why it could not be aborted, if so.
func AbortUploads(ctx context.Context, s store.Uploads, now time.Time, dryRun bool, tell func(u store.Upload, failure string)) UploadReport {
	var rep UploadReport
	for after := (store.UploadMark{}); ; {
		page, next, r := s.ListUploads(ctx, after)
		if r.Outcome != store.OK {
			rep.Reason = fmt.Sprintf("listing uploads: %v", r.Outcome)
			return rep
		}
		for _, u := range page {
			switch {
			case !format.OwnKey(u.Key):
				continue
			case now.Sub(u.Started) < UploadAge:
				rep.Young++
				continue
			}
			rep.Abandoned++
			failure := ""
			if !dryRun {
				if r := s.AbortUpload(ctx, u.Key, u.ID); r.Outcome == store.OK {
					rep.Aborted++
				} else {
					rep.Failed++
					failure = r.Outcome.String()
				}
			}
			if tell != nil {
				tell(u, failure)
			}
		}
		if next == nil || *next == after {
			return rep
		}
		after = *next
	}
}
